from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

default_args = {
    "owner": "data-eng",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="pumpfun_daily_dev_clusters_summary",
    default_args=default_args,
    start_date=datetime(2026, 12, 1),
    schedule="0 4 * * *",
    catchup=False,
    tags=["pumpfun", "devs", "summary"],
) as dag:
    summary = BashOperator(
        task_id="log_dev_reputation_and_funding_counts",
        bash_command=(
            "python3 -c \"import os, clickhouse_connect; "
            "c=clickhouse_connect.get_client("
            "host=os.getenv('CLICKHOUSE_HOST','localhost'),"
            "port=int(os.getenv('CLICKHOUSE_HTTP_PORT','8123')),"
            "username=os.getenv('CLICKHOUSE_USER','pump_user'),"
            "password=os.getenv('CLICKHOUSE_PASSWORD','pump_pass'),"
            "database=os.getenv('CLICKHOUSE_DB','pumpfun')); "
            "print(c.query('SELECT dev_label, count() FROM pumpfun.dev_reputation FINAL GROUP BY dev_label').result_rows); "
            "print(c.query('SELECT rpc_status, count() FROM pumpfun.dev_funding_profiles FINAL GROUP BY rpc_status').result_rows)\""
        ),
    )