"""Airflow 2.10-style TaskFlow DAG for GCS -> validated daily BigQuery partition.

Intended for an existing compatible Cloud Composer environment. Not cloud tested.
"""
from datetime import timedelta
import hashlib
import json
import os

import pendulum
from airflow.decorators import dag, task
from airflow.operators.python import get_current_context
from pipeline_logic import process_csv, jsonl


def settings():
    # Read only at task execution time; no remote I/O while parsing the DAG.
    return (os.environ['DEMO_PROJECT_ID'], os.environ['DEMO_BUCKET'],
            os.environ.get('DEMO_BQ_LOCATION','US'))


@dag(dag_id='retail_daily_sales_demo', start_date=pendulum.datetime(2026,1,15,tz='UTC'),
     schedule='0 0 * * *', catchup=False, max_active_runs=1,
     default_args={'retries':2,'retry_delay':timedelta(minutes=2)},
     tags=['portfolio','retail','gcp'], description='Daily retail ETL with a strict quality gate')
def retail_daily_sales_demo():
    @task
    def locate_input():
        from google.cloud import storage
        project,bucket_name,_=settings()
        ctx=get_current_context()
        # Scheduled run covers the previous complete UTC day.
        business_date=ctx['data_interval_start'].in_timezone('UTC').to_date_string()
        run_key=hashlib.sha256(ctx['run_id'].encode()).hexdigest()[:24]
        name=f'composer-demo/raw/orders/{business_date}.csv'
        blob=storage.Client(project=project).bucket(bucket_name).blob(name)
        blob.reload()
        return {'date':business_date,'object':name,'generation':int(blob.generation),'run_key':run_key}

    @task
    def validate_stage(source):
        from google.cloud import storage
        project,bucket_name,_=settings()
        bucket=storage.Client(project=project).bucket(bucket_name)
        blob=bucket.blob(source['object'],generation=source['generation'])
        text=blob.download_as_bytes(if_generation_match=source['generation']).decode('utf-8-sig')
        clean,rejected,audit=process_csv(text,source['date'])
        prefix=f"composer-demo/staging/{source['date']}/{source['run_key']}"
        bucket.blob(prefix+'/audit.json').upload_from_string(json.dumps(audit),content_type='application/json')
        bucket.blob(prefix+'/rejected.jsonl').upload_from_string(jsonl(rejected),content_type='application/x-ndjson')
        # Failure deliberately blocks every downstream task; audit remains available.
        if audit['quality_gate']!='PASS':
            from airflow.exceptions import AirflowFailException
            raise AirflowFailException(f"Quality gate failed; inspect gs://{bucket_name}/{prefix}/audit.json")
        name=prefix+'/sales.jsonl'
        bucket.blob(name).upload_from_string(jsonl(clean),content_type='application/x-ndjson')
        return {'date':source['date'],'uri':f'gs://{bucket_name}/{name}','clean_records':len(clean)}

    @task
    def load_partition(staged):
        from google.cloud import bigquery
        project,_,location=settings()
        client=bigquery.Client(project=project,location=location)
        # Dedicated demo table and a single UTC date partition only.
        table=f"{project}.composer_portfolio_demo.daily_sales${staged['date'].replace('-','')}"
        cfg=bigquery.LoadJobConfig(
            source_format=bigquery.SourceFormat.NEWLINE_DELIMITED_JSON,
            create_disposition=bigquery.CreateDisposition.CREATE_NEVER,
            write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
            max_bad_records=0)
        job=client.load_table_from_uri(staged['uri'],table,job_config=cfg,location=location)
        job.result()
        if job.output_rows!=staged['clean_records']:
            raise RuntimeError('Loaded row count does not match staged input')
        return {'date':staged['date'],'rows':job.output_rows,'job_id':job.job_id}

    @task
    def reconcile(result):
        from google.cloud import bigquery
        from datetime import date
        project,_,location=settings()
        client=bigquery.Client(project=project,location=location)
        sql=f"SELECT COUNT(*) AS rows_loaded FROM `{project}.composer_portfolio_demo.daily_sales` WHERE order_date = @batch_date"
        config=bigquery.QueryJobConfig(query_parameters=[
            bigquery.ScalarQueryParameter('batch_date','DATE',date.fromisoformat(result['date']))])
        rows=list(client.query(sql,job_config=config,location=location).result())
        if rows[0].rows_loaded!=result['rows']:
            raise RuntimeError('Partition reconciliation mismatch')
        print(json.dumps(result,default=str))

    reconcile(load_partition(validate_stage(locate_input())))


retail_daily_sales_demo()
