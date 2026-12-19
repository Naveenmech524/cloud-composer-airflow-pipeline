"""Local workflow simulation: validate, stage and gate without Airflow or GCP."""
import argparse
import json
from pathlib import Path
from pipeline_logic import process_csv, jsonl


def run(source, output_dir, business_date):
    source, target = Path(source), Path(output_dir)
    outputs = [target/name for name in ('audit.json','rejected.jsonl','sales.jsonl')]
    if source.resolve() in {p.resolve() for p in outputs}:
        raise ValueError('Input cannot be an output file')
    sales, rejects, audit = process_csv(source.read_text(encoding='utf-8-sig'), business_date)
    target.mkdir(parents=True, exist_ok=True)
    output_sales = target/'sales.jsonl'
    if audit['quality_gate']=='PASS':
        output_sales.write_text(jsonl(sales),encoding='utf-8')
    elif output_sales.exists():
        # Avoid leaving yesterday's candidate visible after a failed demo run.
        output_sales.unlink()
    (target/'rejected.jsonl').write_text(jsonl(rejects),encoding='utf-8')
    (target/'audit.json').write_text(json.dumps(audit,indent=2)+'\n',encoding='utf-8')
    return audit


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--input',default='sample_orders.csv')
    parser.add_argument('--date',default='2026-01-15')
    parser.add_argument('--output',default='output')
    args=parser.parse_args()
    report=run(args.input,args.output,args.date)
    print(json.dumps(report,indent=2))
    raise SystemExit(0 if report['quality_gate']=='PASS' else 2)
