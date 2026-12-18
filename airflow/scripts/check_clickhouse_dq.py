from __future__ import annotations

import argparse
import os
import sys
from typing import Any

import clickhouse_connect
from dotenv import load_dotenv

load_dotenv(override=True)


def get_client():
    return clickhouse_connect.get_client(
        host=os.getenv("CLICKHOUSE_HOST", "localhost"),
        port=int(os.getenv("CLICKHOUSE_HTTP_PORT", "8123")),
        username=os.getenv("CLICKHOUSE_USER", "pump_user"),
        password=os.getenv("CLICKHOUSE_PASSWORD", "pump_pass"),
        database=os.getenv("CLICKHOUSE_DB", "pumpfun"),
    )


def scalar(client, query: str, params: dict[str, Any] | None = None) -> Any:
    res = client.query(query, parameters=params or {}).result_rows
    return res[0][0] if res and res[0] else 0


def main() -> None:
    parser = argparse.ArgumentParser(description="ClickHouse Data Quality checks for Pump.fun")
    parser.add_argument("--freshness-minutes", type=int, default=180, help="Допустимый возраст последнего события в raw_pump_events")
    parser.add_argument("--max-dlq-rows", type=int, default=1000, help="Порог строк в kafka_dlq_errors")
    parser.add_argument("--allow-stale-raw", action="store_true", help="Не падать, если коллектор сейчас на паузе")
    args = parser.parse_args()

    client = get_client()
    failures: list[str] = []

    raw_total = int(scalar(client, "SELECT count() FROM pumpfun.raw_pump_events"))
    dlq_total = int(scalar(client, "SELECT count() FROM pumpfun.kafka_dlq_errors"))
    empty_mint = int(scalar(client, "SELECT count() FROM pumpfun.raw_pump_events WHERE mint = ''"))
    neg_sol = int(scalar(client, "SELECT count() FROM pumpfun.raw_pump_events WHERE sol_amount < 0"))
    stale_sec = float(
        scalar(
            client,
            """
            SELECT dateDiff('second', max(event_time), now('UTC'))
            FROM pumpfun.raw_pump_events
            """,
        )
        or 0
    )
    risk_rows = int(scalar(client, "SELECT count() FROM pumpfun.token_risk_scores"))
    funding_rows = int(scalar(client, "SELECT count() FROM pumpfun.dev_funding_profiles"))

    print(
        f"[DQ] raw_total={raw_total} | stale_sec={stale_sec:.0f}s | dlq_total={dlq_total} "
        f"| empty_mint={empty_mint} | neg_sol={neg_sol} | risk_rows={risk_rows} | funding_rows={funding_rows}"
    )

    if raw_total == 0:
        failures.append("raw_pump_events пуста")
    elif stale_sec > args.freshness_minutes * 60 and not args.allow_stale_raw:
        failures.append(f"raw_pump_events устарела на {stale_sec:.0f}s (лимит {args.freshness_minutes * 60}s)")

    if dlq_total > args.max_dlq_rows:
        failures.append(f"kafka_dlq_errors превысила порог: {dlq_total} > {args.max_dlq_rows}")

    if empty_mint > 0:
        failures.append(f"Найдены записи с пустым mint: {empty_mint}")

    if neg_sol > 0:
        failures.append(f"Найдены записи с отрицательным sol_amount: {neg_sol}")

    if failures:
        for item in failures:
            print(f"[DQ FAIL] {item}")
        sys.exit(1)

    print("[DQ OK] Все проверки пройдены.")


if __name__ == "__main__":
    main()