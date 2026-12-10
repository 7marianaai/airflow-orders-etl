import argparse
import hashlib
import json
import os
from contextlib import closing
from pathlib import Path

import psycopg2
from psycopg2.extras import execute_values

PROJECT = Path(__file__).resolve().parents[1]
SAMPLE_DATA = PROJECT / 'sample_data'
SQL = PROJECT / 'sql'


def connect():
    return psycopg2.connect(
        host=os.environ['POSTGRES_HOST'],
        user=os.environ['POSTGRES_USER'],
        password=os.environ['POSTGRES_PASSWORD'],
        dbname=os.environ['POSTGRES_DB'],
    )


def extract(cursor, batch_id):
    blob = (SAMPLE_DATA / f'{batch_id}.json').read_bytes()
    records = json.loads(blob)
    if not isinstance(records, list) or not records:
        raise ValueError(f'{batch_id}: ожидается непустой массив заказов')

    sha256 = hashlib.sha256(blob).hexdigest()
    cursor.execute(
        '''INSERT INTO stg.batches (batch_id, sha256) VALUES (%s, %s)
           ON CONFLICT (batch_id) DO NOTHING RETURNING batch_id''',
        (batch_id, sha256),
    )
    if cursor.fetchone() is None:
        cursor.execute('SELECT sha256 FROM stg.batches WHERE batch_id = %s', (batch_id,))
        if cursor.fetchone()[0] != sha256:
            raise ValueError(f'{batch_id}: содержимое пакета изменилось')
        print(f'{batch_id}: повтор, вход STG сохранён')
        return

    values = [
        (batch_id, row_no, row.get('id'), row.get('date'), row.get('customer_id'),
         row.get('total'), row.get('status'))
        for row_no, row in enumerate(records, start=1)
    ]
    execute_values(
        cursor,
        '''INSERT INTO stg.orders
           (batch_id, row_no, order_id, order_date_text, customer_id, amount_text, status_text)
           VALUES %s''',
        values,
    )
    print(f'{batch_id}: загружено строк в STG: {len(values)}')


def check_quality(cursor, batch_id):
    failures = []
    for rule, filename in [('unique', '02_unique.sql'), ('not_null', '03_not_null.sql')]:
        cursor.execute((SQL / filename).read_text(), {'batch_id': batch_id})
        rows = cursor.fetchall()
        print(f'{batch_id}: {rule}, нарушений: {len(rows)}')
        if rows:
            failures.append(f'{rule}: {rows[:5]}')
    if failures:
        raise ValueError(f'{batch_id}: проверки качества не пройдены: {", ".join(failures)}')


def load_ods(cursor, batch_id):
    cursor.execute(
        'SELECT processed_at FROM stg.batches WHERE batch_id = %s FOR UPDATE',
        (batch_id,),
    )
    batch = cursor.fetchone()
    if batch is None:
        raise ValueError(f'{batch_id}: пакет отсутствует в STG')
    if batch[0] is not None:
        print(f'{batch_id}: пакет уже обработан, добавлено строк в ODS: 0')
        return

    cursor.execute((SQL / '04_load_ods.sql').read_text(), {'batch_id': batch_id})
    inserted = cursor.rowcount
    cursor.execute(
        'UPDATE stg.batches SET processed_at = CURRENT_TIMESTAMP WHERE batch_id = %s',
        (batch_id,),
    )
    print(f'{batch_id}: добавлено строк в ODS: {inserted}, пакет отмечен обработанным')


def main():
    actions = {'extract': extract, 'check': check_quality, 'load': load_ods}
    parser = argparse.ArgumentParser()
    parser.add_argument('action', choices=actions)
    parser.add_argument('batch_id', choices=sorted(path.stem for path in SAMPLE_DATA.glob('*.json')))
    args = parser.parse_args()

    with closing(connect()) as conn, conn, conn.cursor() as cursor:
        actions[args.action](cursor, args.batch_id)


if __name__ == '__main__':
    main()
