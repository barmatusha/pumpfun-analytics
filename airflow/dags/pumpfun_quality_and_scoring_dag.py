from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

default_args = {
    "owner": "data-eng",
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="pumpfun_quality_and_enrichment",
    default_args=default_args,
    start_date=datetime(2026, 12, 1),
    schedule="0 * * * *",
    catchup=False,
    tags=["pumpfun", "dq", "helius"],
) as dag:
    dq_check = BashOperator(
        task_id="check_clickhouse_dq",
        bash_command="python3 /opt/airflow/scripts/check_clickhouse_dq.py --allow-stale-raw",
    )

    helius_enrichment = BashOperator(
        task_id="enrich_suspicious_devs_helius",
        bash_command=(
            "if [ -n \"$HELIUS_API_KEY\" ] || [ -n \"$HELIUS_RPC_URL\" ]; then "
            "python3 /opt/airflow/enrichment/helius_dev_enrichment.py --limit 10 --max-sigs 8 --sleep-sec 0.4; "
            "else echo 'HELIUS credentials not set, skipping enrichment'; fi"
        ),
    )

    dq_check >> helius_enrichment