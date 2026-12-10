from datetime import timedelta

import pendulum
from airflow import DAG
from airflow.models.param import Param
from airflow.operators.bash import BashOperator

with DAG(
    dag_id='orders_etl',
    start_date=pendulum.datetime(2026, 1, 1, tz='UTC'),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args={
        'retries': 1,
        'retry_delay': timedelta(seconds=10),
        'execution_timeout': timedelta(minutes=10),
    },
    params={
        'batch_id': Param('batch_001', type='string',
                          enum=['batch_001', 'batch_002', 'batch_bad']),
    },
    tags=['orders', 'hw_2'],
) as dag:
    task_env = {'BATCH_ID': '{{ params.batch_id }}'}

    extract_to_stg = BashOperator(
        task_id='extract_to_stg',
        bash_command='python /app/src/pipeline.py extract "$BATCH_ID"',
        env=task_env, append_env=True, skip_on_exit_code=None,
    )
    check_quality = BashOperator(
        task_id='check_quality',
        bash_command='python /app/src/pipeline.py check "$BATCH_ID"',
        env=task_env, append_env=True, skip_on_exit_code=None,
        retries=0,
    )
    load_ods = BashOperator(
        task_id='load_ods',
        bash_command='python /app/src/pipeline.py load "$BATCH_ID"',
        env=task_env, append_env=True, skip_on_exit_code=None,
    )

    extract_to_stg >> check_quality >> load_ods
