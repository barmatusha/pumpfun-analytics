import argparse
import asyncio
import json
import os
import time
from collections import Counter, deque
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

import websockets
from aiokafka import AIOKafkaProducer
from dotenv import load_dotenv
from redis.asyncio import Redis

load_dotenv()

ENDPOINTS = {
    "pumpdev": "wss://pumpdev.io/ws",
    "pumpportal": "wss://pumpportal.fun/api/data",
}


@dataclass
class WatchSlot:
    mint: str
    creator: str
    created_at_monotonic: float
    created_at_ms: int


def build_ws_url(provider: str, api_key: str | None) -> str:
    base_url = ENDPOINTS[provider]
    if not api_key:
        return base_url
    param_name = "key" if provider == "pumpdev" else "api-key"
    return f"{base_url}?{param_name}={api_key}"


def utc_now_ms() -> int:
    return int(datetime.now(timezone.utc).timestamp() * 1000)


def to_float(val: Any, default: float = 0.0) -> float:
    if val is None:
        return default
    try:
        return float(val)
    except (TypeError, ValueError):
        return default


def to_uint8_bool(val: Any) -> int:
    return 1 if bool(val) else 0


def classify_event(payload: dict[str, Any]) -> str:
    tx_type = payload.get("txType")
    if tx_type == "create":
        return "create"
    if tx_type in ("buy", "sell"):
        return "trade"
    if tx_type == "migrate" or (payload.get("pool") == "pump-amm" and "txType" not in payload):
        return "migrate"
    if "message" in payload or "errors" in payload or payload.get("type") in ("subscribed", "unsubscribed"):
        return "service"
    return "unknown"


def normalize_event(payload: dict[str, Any], provider: str, event_kind: str, ingested_ms: int) -> dict[str, Any]:
    """Приводит сырой JSON сокета к строгой схеме таблицы pumpfun.kafka_pump_events."""
    v_sol = to_float(payload.get("vSolInBondingCurve"))
    v_tok = to_float(payload.get("vTokensInBondingCurve"))
    spot_price = (v_sol / v_tok) if v_tok > 0 else 0.0

    raw_token_amount = payload.get("initialBuy") if event_kind == "create" else payload.get("tokenAmount")
    raw_quote_amount = (
        payload.get("initialQuoteAmount")
        if (event_kind == "create" and payload.get("quoteAmount") is None)
        else payload.get("quoteAmount")
    )

    return {
        "ingested_at_ms": ingested_ms,
        "provider": provider,
        "event_kind": event_kind,
        "tx_type": str(payload.get("txType") or event_kind),
        "signature": str(payload.get("signature") or ""),
        "mint": str(payload.get("mint") or ""),
        "trader_public_key": str(payload.get("traderPublicKey") or ""),
        "bonding_curve_key": str(payload.get("bondingCurveKey") or ""),
        "token_amount": to_float(raw_token_amount),
        "sol_amount": to_float(payload.get("solAmount")),
        "quote_mint": str(payload.get("quoteMint") or ""),
        "quote_amount": to_float(raw_quote_amount),
        "quote_decimals": int(payload.get("quoteTokenDecimals") or 9),
        "v_sol_in_bonding_curve": v_sol,
        "v_tokens_in_bonding_curve": v_tok,
        "v_quote_in_bonding_curve": to_float(payload.get("vQuoteInBondingCurve")),
        "market_cap_sol": to_float(payload.get("marketCapSol")),
        "market_cap_quote": to_float(payload.get("marketCapQuote")),
        "spot_price_sol": spot_price,
        "name": str(payload.get("name") or ""),
        "symbol": str(payload.get("symbol") or ""),
        "uri": str(payload.get("uri") or ""),
        "token_program": str(payload.get("tokenProgram") or ""),
        "is_mayhem_mode": to_uint8_bool(payload.get("isMayhemMode")),
        "is_cashback_enabled": to_uint8_bool(payload.get("isCashbackEnabled")),
        "is_holder_reward": to_uint8_bool(payload.get("isHolderReward")),
    }


async def push_redis_pulse(redis_client: Redis, row: dict[str, Any]) -> None:
    """Обновляет секундный счетчик в Redis и публикует событие для live-дашборда."""
    sec_epoch = row["ingested_at_ms"] // 1000
    bucket_key = f"pump:sec:{sec_epoch}"
    event_kind = row["event_kind"]
    tx_type = row["tx_type"]

    pipe = redis_client.pipeline(transaction=False)
    if event_kind == "create":
        pipe.hincrby(bucket_key, "creates", 1)
    elif event_kind == "trade":
        pipe.hincrby(bucket_key, "trades", 1)
        pipe.hincrby(bucket_key, "buys" if tx_type == "buy" else "sells", 1)
        pipe.hincrbyfloat(bucket_key, "volume_sol", row["sol_amount"])
    elif event_kind == "migrate":
        pipe.hincrby(bucket_key, "migrates", 1)

    pipe.expire(bucket_key, 120)

    live_tick = {
        "ts_ms": row["ingested_at_ms"],
        "kind": event_kind,
        "side": tx_type,
        "mint": row["mint"],
        "symbol": row["symbol"],
        "sol": round(row["sol_amount"], 4),
        "mcap_sol": round(row["market_cap_sol"], 2),
    }
    pipe.publish("pump:live_feed", json.dumps(live_tick, ensure_ascii=False))
    await pipe.execute()


async def stream_loop(
    provider: str,
    api_key: str | None,
    max_tracked_tokens: int,
    min_watch_sec: float,
    kafka_bootstrap: str,
    kafka_topic: str,
    redis_url: str,
) -> None:
    ws_url = build_ws_url(provider, api_key)
    auth_mode = "API-ключ активен" if api_key else "анонимный режим"
    print(f"[AUTH] Провайдер: {provider} ({auth_mode})")

    producer = AIOKafkaProducer(
        bootstrap_servers=kafka_bootstrap,
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
    )
    redis_client = Redis.from_url(redis_url, decode_responses=True)

    await producer.start()
    await redis_client.ping()
    print(f"[READY] Redpanda ({kafka_bootstrap} -> topic '{kafka_topic}') и Redis подключены.")
    print(f"[START] Слушаем {provider} | Окно сделок: {max_tracked_tokens} токенов (Ctrl+C для остановки)\n")

    counters: Counter = Counter()
    active_slots: deque[WatchSlot] = deque()
    started_at = time.monotonic()
    last_log_ts = started_at

    try:
        while True:
            try:
                async with websockets.connect(ws_url, ping_interval=20, ping_timeout=20) as ws:
                    await ws.send(json.dumps({"method": "subscribeNewToken"}))
                    if provider == "pumpportal":
                        await ws.send(json.dumps({"method": "subscribeMigration"}))

                    if active_slots and max_tracked_tokens > 0:
                        keys = [slot.mint for slot in active_slots]
                        await ws.send(json.dumps({"method": "subscribeTokenTrade", "keys": keys}))

                    while True:
                        try:
                            raw_msg = await asyncio.wait_for(ws.recv(), timeout=30.0)
                        except asyncio.TimeoutError:
                            print("[WARN] 30 сек тишины на сокете — переподключаемся...")
                            break

                        ingested_ms = utc_now_ms()
                        now_mono = time.monotonic()

                        try:
                            payload = json.loads(raw_msg)
                        except json.JSONDecodeError:
                            counters["bad_json"] += 1
                            continue

                        if not isinstance(payload, dict):
                            continue

                        event_kind = classify_event(payload)
                        if event_kind in ("service", "unknown"):
                            msg_text = str(payload).lower()
                            if any(
                                w in msg_text
                                for w in ("error", "quota", "limit", "invalid", "exceeded", "unauthorized")
                            ):
                                print(f"[PROVIDER WARN] {payload}")
                            counters[event_kind] += 1
                            continue

                        row = normalize_event(payload, provider, event_kind, ingested_ms)
                        mint = row["mint"]
                        if not mint:
                            continue

                        if event_kind == "create" and max_tracked_tokens > 0:
                            slot_obj = WatchSlot(
                                mint=mint,
                                creator=row["trader_public_key"],
                                created_at_monotonic=now_mono,
                                created_at_ms=ingested_ms,
                            )
                            if len(active_slots) < max_tracked_tokens:
                                active_slots.append(slot_obj)
                                await ws.send(json.dumps({"method": "subscribeTokenTrade", "keys": [mint]}))
                            elif (now_mono - active_slots[0].created_at_monotonic) >= min_watch_sec:
                                expired = active_slots.popleft()
                                await ws.send(
                                    json.dumps({"method": "unsubscribeTokenTrade", "keys": [expired.mint]})
                                )
                                active_slots.append(slot_obj)
                                await ws.send(json.dumps({"method": "subscribeTokenTrade", "keys": [mint]}))

                        await producer.send(kafka_topic, value=row, key=mint.encode("utf-8"))
                        await push_redis_pulse(redis_client, row)

                        counters[event_kind] += 1
                        counters["published_total"] += 1

                        if (now_mono - last_log_ts) >= 5.0:
                            uptime = int(now_mono - started_at)
                            rate = counters["published_total"] / max(1.0, now_mono - started_at)
                            print(
                                f"[{uptime:>4}s] published={counters['published_total']} (~{rate:.1f}/s) | "
                                f"creates={counters['create']} | trades={counters['trade']} | "
                                f"migrates={counters['migrate']} | watching={len(active_slots)}"
                            )
                            last_log_ts = now_mono

            except websockets.ConnectionClosed as exc:
                print(f"[WARN] WebSocket закрыт (code={exc.code}). Реконнект через 3 сек...")
                await asyncio.sleep(3)
            except Exception as exc:
                print(f"[ERROR] Ошибка цикла: {exc}. Реконнект через 5 сек...")
                await asyncio.sleep(5)
    finally:
        print("\n[SHUTDOWN] Закрываем соединения с Redpanda и Redis...")
        await producer.stop()
        await redis_client.aclose()


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Pump.fun Live Stream Collector -> Redpanda & Redis")
    parser.add_argument("--provider", choices=["pumpdev", "pumpportal"], default="pumpdev")
    parser.add_argument("--api-key", default=None, help="Переопределить ключ из .env")
    parser.add_argument("--max-tokens", type=int, default=None)
    parser.add_argument("--min-watch-sec", type=float, default=20.0)
    parser.add_argument("--kafka-bootstrap", default="localhost:19092")
    parser.add_argument("--kafka-topic", default="pump_events")
    parser.add_argument("--redis-url", default="redis://localhost:6379/0")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    env_key = os.getenv("PUMPDEV_API_KEY") if args.provider == "pumpdev" else os.getenv("PUMPPORTAL_API_KEY")
    resolved_key = (args.api_key or env_key or "").strip() or None

    if args.max_tokens is not None:
        effective_max = args.max_tokens
    elif args.provider == "pumpportal" and not resolved_key:
        effective_max = 0
    else:
        effective_max = 15 if resolved_key else 5

    try:
        asyncio.run(
            stream_loop(
                provider=args.provider,
                api_key=resolved_key,
                max_tracked_tokens=effective_max,
                min_watch_sec=args.min_watch_sec,
                kafka_bootstrap=args.kafka_bootstrap,
                kafka_topic=args.kafka_topic,
                redis_url=args.redis_url,
            )
        )
    except KeyboardInterrupt:
        pass