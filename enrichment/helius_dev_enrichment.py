from __future__ import annotations

import argparse
import json
import os
import time
import urllib.error
import urllib.request
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

import clickhouse_connect
from dotenv import load_dotenv

load_dotenv(override=True)

CREATE_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS pumpfun.dev_funding_profiles
(
    creator              String,
    dev_label            LowCardinality(String),
    avg_risk_score       Float64,
    funding_source       String,
    funding_tx_signature String,
    funding_sol          Float64,
    tx_sampled_count     UInt32,
    first_seen_at        Nullable(DateTime64(3, 'UTC')),
    rpc_status           LowCardinality(String),
    enriched_at          DateTime64(3, 'UTC')
)
ENGINE = ReplacingMergeTree(enriched_at)
ORDER BY (creator)
"""


@dataclass
class FundingResult:
    creator: str
    dev_label: str
    avg_risk_score: float
    funding_source: str
    funding_tx_signature: str
    funding_sol: float
    tx_sampled_count: int
    first_seen_iso: str | None
    rpc_status: str


def resolve_helius_url(cli_url: str | None) -> str:
    if cli_url and cli_url.strip():
        return cli_url.strip()
    env_url = (os.getenv("HELIUS_RPC_URL") or "").strip()
    if env_url:
        return env_url
    api_key = (os.getenv("HELIUS_API_KEY") or "").strip()
    if not api_key:
        raise ValueError("Не задан HELIUS_API_KEY или HELIUS_RPC_URL в окружении / .env")
    return f"https://mainnet.helius-rpc.com/?api-key={api_key}"


def rpc_call(rpc_url: str, method: str, params: list[Any], retries: int = 3) -> Any:
    payload = json.dumps({"jsonrpc": "2.0", "id": 1, "method": method, "params": params}).encode("utf-8")
    req = urllib.request.Request(
        rpc_url,
        data=payload,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    backoff = 1.0
    for attempt in range(1, retries + 1):
        try:
            with urllib.request.urlopen(req, timeout=20) as resp:
                body = json.loads(resp.read().decode("utf-8"))
            if "error" in body:
                raise RuntimeError(f"RPC error ({method}): {body['error']}")
            return body.get("result")
        except urllib.error.HTTPError as exc:
            if exc.code == 429 and attempt < retries:
                time.sleep(backoff)
                backoff *= 2
                continue
            raise
        except (urllib.error.URLError, TimeoutError):
            if attempt < retries:
                time.sleep(backoff)
                backoff *= 2
                continue
            raise


def extract_funding_from_tx(tx_result: dict[str, Any] | None, wallet: str) -> tuple[str, float]:
    """Ищет отправителя входящего перевода SOL на кошелёк дева в parsed-транзакции."""
    if not tx_result:
        return "", 0.0

    meta = tx_result.get("meta") or {}
    if meta.get("err") is not None:
        return "", 0.0

    message = (tx_result.get("transaction") or {}).get("message") or {}
    instructions: list[dict[str, Any]] = list(message.get("instructions") or [])

    for inner_group in meta.get("innerInstructions") or []:
        instructions.extend(inner_group.get("instructions") or [])

    for ix in instructions:
        if ix.get("program") != "system":
            continue
        parsed = ix.get("parsed") or {}
        if parsed.get("type") != "transfer":
            continue
        info = parsed.get("info") or {}
        if info.get("destination") == wallet:
            source = str(info.get("source") or "")
            lamports = float(info.get("lamports") or 0)
            if source:
                return source, round(lamports / 1_000_000_000, 6)

    return "", 0.0


def inspect_dev_wallet(rpc_url: str, creator: str, dev_label: str, avg_risk_score: float, max_sigs: int) -> FundingResult:
    sigs = rpc_call(rpc_url, "getSignaturesForAddress", [creator, {"limit": max_sigs}]) or []
    if not sigs:
        return FundingResult(creator, dev_label, avg_risk_score, "", "", 0.0, 0, None, "no_signatures")

    # Идём от самых старых сигнатур в выборке — выше шанс поймать первичный депозит SOL
    ordered = list(reversed(sigs))
    first_block_time = ordered[0].get("blockTime")
    first_seen_iso = (
        datetime.fromtimestamp(first_block_time, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
        if isinstance(first_block_time, (int, float))
        else None
    )

    for entry in ordered:
        sig = entry.get("signature")
        if not sig:
            continue
        try:
            tx = rpc_call(
                rpc_url,
                "getTransaction",
                [sig, {"encoding": "jsonParsed", "maxSupportedTransactionVersion": 1}],
            )
        except RuntimeError as exc:
            if "maxSupportedTransactionVersion" not in str(exc):
                raise
            tx = rpc_call(
                rpc_url,
                "getTransaction",
                [sig, {"encoding": "jsonParsed", "maxSupportedTransactionVersion": 0}],
            )
        source, sol_amount = extract_funding_from_tx(tx, creator)
        if source:
            return FundingResult(
                creator=creator,
                dev_label=dev_label,
                avg_risk_score=avg_risk_score,
                funding_source=source,
                funding_tx_signature=sig,
                funding_sol=sol_amount,
                tx_sampled_count=len(sigs),
                first_seen_iso=first_seen_iso,
                rpc_status="ok",
            )

    return FundingResult(
        creator=creator,
        dev_label=dev_label,
        avg_risk_score=avg_risk_score,
        funding_source="",
        funding_tx_signature=str(ordered[0].get("signature") or ""),
        funding_sol=0.0,
        tx_sampled_count=len(sigs),
        first_seen_iso=first_seen_iso,
        rpc_status="funding_not_found",
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="Targeted Helius RPC enrichment for suspicious Pump.fun devs")
    parser.add_argument("--limit", type=int, default=15, help="Сколько девов проверить за один запуск")
    parser.add_argument("--min-risk-score", type=float, default=40.0, help="Минимальный avg_risk_score для отбора")
    parser.add_argument("--max-sigs", type=int, default=10, help="Глубина выборки сигнатур на кошелёк")
    parser.add_argument("--sleep-sec", type=float, default=0.25, help="Пауза между RPC-запросами")
    parser.add_argument("--helius-url", default=None, help="Переопределить HELIUS_RPC_URL")
    parser.add_argument("--dry-run", action="store_true", help="Не писать результаты в ClickHouse")
    args = parser.parse_args()

    rpc_url = resolve_helius_url(args.helius_url)

    ch_client = clickhouse_connect.get_client(
        host=os.getenv("CLICKHOUSE_HOST", "localhost"),
        port=int(os.getenv("CLICKHOUSE_HTTP_PORT", "8123")),
        username=os.getenv("CLICKHOUSE_USER", "pump_user"),
        password=os.getenv("CLICKHOUSE_PASSWORD", "pump_pass"),
        database=os.getenv("CLICKHOUSE_DB", "pumpfun"),
    )
    ch_client.command(CREATE_TABLE_SQL)

    query = """
    SELECT
        creator,
        dev_label,
        avg_risk_score
    FROM pumpfun.dev_reputation FINAL
    WHERE dev_label IN ('serial_rugger', 'suspicious_factory')
       OR avg_risk_score >= %(min_risk)s
    ORDER BY
        CASE dev_label WHEN 'serial_rugger' THEN 0 WHEN 'suspicious_factory' THEN 1 ELSE 2 END,
        avg_risk_score DESC
    LIMIT %(lim)s
    """
    rows = ch_client.query(query, parameters={"min_risk": args.min_risk_score, "lim": args.limit}).result_rows

    if not rows:
        print("[HELIUS] Кандидатов для обогащения не найдено.")
        return

    now_dt = datetime.now(timezone.utc)
    results: list[FundingResult] = []

    for creator, dev_label, avg_risk_score in rows:
        try:
            res = inspect_dev_wallet(
                rpc_url=rpc_url,
                creator=str(creator),
                dev_label=str(dev_label),
                avg_risk_score=float(avg_risk_score or 0.0),
                max_sigs=args.max_sigs,
            )
        except Exception as exc:
            print(f"[WARN] {creator}: {exc}")
            res = FundingResult(
                creator=str(creator),
                dev_label=str(dev_label),
                avg_risk_score=float(avg_risk_score or 0.0),
                funding_source="",
                funding_tx_signature="",
                funding_sol=0.0,
                tx_sampled_count=0,
                first_seen_iso=None,
                rpc_status="error",
            )
        results.append(res)
        print(
            f"[HELIUS] {res.creator[:8]}... | label={res.dev_label} | status={res.rpc_status} "
            f"| funder={res.funding_source[:8] if res.funding_source else '-'} ({res.funding_sol} SOL)"
        )
        time.sleep(args.sleep_sec)

    if args.dry_run:
        print("[DRY-RUN] Запись в ClickHouse пропущена.")
        return

    insert_rows = [
        [
            r.creator,
            r.dev_label,
            r.avg_risk_score,
            r.funding_source,
            r.funding_tx_signature,
            r.funding_sol,
            r.tx_sampled_count,
            r.first_seen_iso,
            r.rpc_status,
            now_dt,
        ]
        for r in results
    ]
    ch_client.insert(
        "pumpfun.dev_funding_profiles",
        insert_rows,
        column_names=[
            "creator",
            "dev_label",
            "avg_risk_score",
            "funding_source",
            "funding_tx_signature",
            "funding_sol",
            "tx_sampled_count",
            "first_seen_at",
            "rpc_status",
            "enriched_at",
        ],
    )
    print(f"[OK] Записано профилей в pumpfun.dev_funding_profiles: {len(insert_rows)}")


if __name__ == "__main__":
    main()