# Cloud Composer / Apache Airflow — Daily Retail Sales Pipeline

Portfolio demonstration of scheduled orchestration for synthetic USD retail transactions. This is not a client project or a production deployment. The local simulation and tests were run; Airflow, Cloud Composer and BigQuery were not executed.

![Architecture](architecture.png)

## Business objective

Validate a daily CSV before replacing a corresponding date partition in an isolated BigQuery analytics table. Failed validation blocks all downstream tasks; audit and rejected-record files remain available. Airflow manages sequencing, retries and scheduling. The local simulator demonstrates the same validation and gate without cloud dependencies.

## Workflow

| Task | Purpose |
|---|---|
| locate_input | Find the previous complete UTC day's CSV in Cloud Storage; record its object generation |
| validate_stage | Read the specified generation, validate all rows, transform dollars to integer cents, and write audit/reject files; fail if any row is invalid |
| load_partition | Load the staged NDJSON into the single date partition of a pre-created BigQuery demo table |
| reconcile | Check the BigQuery partition's row count against the successful load |

The DAG uses Airflow 2.10-style TaskFlow, scheduled daily at 00:00 UTC, with catchup disabled, two task retries for ordinary transient failures and a maximum of one active run. The validation gate fails without retries for intentionally dirty data. Pass metadata through XCom, not full records. The Python validator holds a small batch in memory. Each run has its own staging prefix derived from the DAG run ID.

## Files

| File | Purpose |
|---|---|
| composer_dag.py | Airflow DAG (4 tasks) |
| pipeline_logic.py | Shared validation and transformation |
| run_local.py | Cloud-free simulation |
| sample_orders.csv / sample_bad_orders.csv | Synthetic clean and dirty scenarios |
| test_pipeline.py | Eight automated Python tests |
| create_tables.sql / analytics.sql | BigQuery demo table and sample analysis |
| sample_pass_report.json / sample_fail_report.json | Actual local audit results |
| sample_sales_output.jsonl / sample_rejected_output.jsonl | Actual sample outputs |
| architecture.png / architecture.dot | Diagram and editable source |
| requirements.txt | Optional cloud client dependencies |

All files are at the repository root to simplify GitHub browser uploads. Upload the extracted files, not just the ZIP.

## Local execution

Python 3.10+ with no additional libraries:

```bash
python -m unittest -v
python run_local.py --input sample_orders.csv --date 2026-01-15 --output output/good
python run_local.py --input sample_bad_orders.csv --date 2026-01-15 --output output/bad
```

The second sample intentionally exits with code 2. The local runner writes candidate sales only if the gate passes. A malformed CSV/header fails the run before publishing outputs; use a separate output directory per run rather than relying on stale files.

| Scenario | Input | Valid | Rejected | Gate |
|---|---:|---:|---:|---|
| Clean sample | 8 | 8 | 0 | PASS |
| Dirty sample | 5 | 1 | 4 | FAIL |

Clean completed-sales revenue: USD 267.99. Invalid quantity, a wrong batch date and two copies of a duplicate key cause the dirty batch to fail. The valid candidate in the dirty batch is not published. The audit records candidate revenue before the gate. Cancelled and returned orders contribute zero to this simplified revenue metric.

## Cloud setup (optional — not verified)

Use an existing **Airflow 2.10-compatible** Cloud Composer environment and a dedicated demo project/dataset in a suitable region. This example does not provision Composer or infrastructure. Check your environment's supported package versions and bundled Google client libraries before installing any dependencies; use its supported dependency management rather than replacing the installed Airflow version.

- Enable Cloud Storage and BigQuery and configure the worker service account with read access to the source, write/read access to the staging objects, BigQuery job creation and target dataset write/query rights. No keys should be committed.
- Create a dedicated GCS bucket compatible with your BigQuery location.
- Replace YOUR_PROJECT_ID in create_tables.sql and run the script in BigQuery. The destination is deliberately fixed to composer_portfolio_demo.daily_sales, partitioned by order_date.
- Set Composer environment variables DEMO_PROJECT_ID, DEMO_BUCKET (bucket name, without gs://), and DEMO_BQ_LOCATION (for example US). Use matching locations and approved credentials.
- Upload both composer_dag.py and pipeline_logic.py into the environment's DAGs folder. The supporting module must be importable by Airflow workers and the scheduler. Inspect DAG import errors before enabling it.
- Inspect the scheduled run's data_interval_start in Airflow to know which UTC day is processed. Upload a sample CSV with all order_date values set to that day using this object convention:

```text
gs://YOUR_BUCKET/composer-demo/raw/orders/YYYY-MM-DD.csv
```

For the included fixed-date sample, the object is composer-demo/raw/orders/2026-01-15.csv. A historical test needs a matching data interval; manually triggered runs may use a different interval. Do not simply expect the old sample date to match today's schedule. To test a current scheduled run, change all sample dates and filename to match that run's data interval.

- Enable the DAG for the desired run in the Airflow UI. Observe locate_input → validate_stage → load_partition → reconcile. When the input is missing, locate_input retries and eventually fails. When quality fails, downstream load must not run.
- Inspect the audit under composer-demo/staging/YYYY-MM-DD/<run-key>/ and check the destination partition. Run analytics.sql after setting the project placeholder.
- Pause the DAG when finished. Composer environments and cloud resources can incur ongoing charges; delete only demo resources you created specifically for this example.

**Load behavior:** WRITE_TRUNCATE operates on a date-decorated destination in the isolated demo table. It assumes every accepted file is a complete snapshot of that date. Re-executing a successful load replaces that date rather than appending duplicates; do not use this approach with partial incremental files or a production table. The reconciliation checks row counts, not full business-key reconciliation. No automatic downstream load is performed by the local simulator.

## Verification and limitations

Eight local Python tests passed and both scenarios ran. DAG source syntax passed compilation. No Airflow installation, DAG import test, actual scheduler run, GCS access, BigQuery load, IAM test, or cloud SQL execution was performed in the authoring environment. In real projects use a separate dependency package, persisted audit identifiers, monitoring/alerts, schema contracts, cleanup and data governance. Pin compatible package versions after checking the target Composer image. This is a small educational sample, not production-grade orchestration.

## References

- Apache Airflow 2.10 TaskFlow: https://airflow.apache.org/docs/apache-airflow/2.10.5/tutorial/taskflow.html
- Airflow scheduling concepts: https://airflow.apache.org/docs/apache-airflow/2.10.5/faq.html
- Composer DAG deployment: https://docs.cloud.google.com/composer/docs/composer-3/manage-dags
