"""Pure validation and transformation functions for an isolated daily demo."""
import csv
import io
import re
from collections import Counter
from datetime import date
from decimal import Decimal
import json

FIELDS = ['order_id', 'customer_id', 'order_date', 'quantity', 'unit_price', 'status']


def process_csv(text, business_date):
    expected_date = date.fromisoformat(business_date).isoformat()
    if expected_date != business_date:
        raise ValueError('Use YYYY-MM-DD for business_date')
    reader = csv.DictReader(io.StringIO(text.lstrip('\ufeff'), newline=''), strict=True)
    if reader.fieldnames != FIELDS:
        raise ValueError('Input header does not match the expected CSV schema')
    rows = list(reader)
    if any(None in row or any(v is None for v in row.values()) for row in rows):
        raise ValueError('Input contains an incorrect number of columns')
    rows = [{k: v.strip() for k,v in row.items()} for row in rows]
    counts = Counter(row['order_id'] for row in rows if row['order_id'])
    clean, rejected = [], []
    for index, row in enumerate(rows, 1):
        errors = []
        if not re.fullmatch(r'O[0-9]{3,10}', row['order_id']):
            errors.append('invalid_order_id')
        if not re.fullmatch(r'C[0-9]{3,10}', row['customer_id']):
            errors.append('invalid_customer_id')
        if row['order_id'] and counts[row['order_id']] > 1:
            errors.append('duplicate_order_id')
        if row['order_date'] != expected_date:
            errors.append('order_date_not_in_batch')
        qty, price = row['quantity'], row['unit_price']
        if not re.fullmatch(r'[0-9]{1,6}', qty) or not 1 <= int(qty) <= 100000:
            errors.append('invalid_quantity')
        if not re.fullmatch(r'[0-9]{1,7}(\.[0-9]{1,2})?', price):
            errors.append('invalid_unit_price')
        elif not Decimal('0.01') <= Decimal(price) <= Decimal('1000000.00'):
            errors.append('invalid_unit_price')
        if row['status'] not in {'COMPLETED','CANCELLED','RETURNED'}:
            errors.append('invalid_status')
        if errors:
            rejected.append({'record_number':index,'row':row,'errors':errors})
        else:
            cents = int(Decimal(price)*100)
            clean.append({'order_id':row['order_id'],'customer_id':row['customer_id'],
                          'order_date':expected_date,'quantity':int(qty),'unit_price_cents':cents,
                          'status':row['status'],
                          'revenue_cents':int(qty)*cents if row['status']=='COMPLETED' else 0})
    audit = {'business_date':expected_date,'input_records':len(rows),'clean_records':len(clean),
             'rejected_records':len(rejected),'revenue_cents':sum(r['revenue_cents'] for r in clean),
             'quality_gate':'PASS' if rows and not rejected else 'FAIL'}
    return clean, rejected, audit


def jsonl(rows):
    return ''.join(json.dumps(row,sort_keys=True)+'\n' for row in rows)
