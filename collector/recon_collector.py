import argparse
import asyncio
import json
import time
from collections import Counter, deque
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import websockets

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


@dataclass
class ReconStats:
    started_at: float = field(default_factory=time.monotonic)
    counts: Counter = field(default_factory=Counter)
    seen_creates: dict[str, WatchSlot] = field(default_factory=dict)
    seen_signatures: Counter = field(default_factory=Counter)
    field_keys_by_type: dict[str, set[str]] = field(
        default_factory=lambda: {"create": set(), "trade": set(), "migrate": set(), "service": set()}
    )
    anomalies: Counter = field(default_factory=Counter)


def utc_now_ms() -> int:
    return int(datetime.now(timezone.utc).timestamp() * 1000)


def safe_spot_price_sol(event: dict[str, Any]) -> float | None:
    """Безопасный расчет цены из виртуальных резервов bonding curve."""
    v_sol = event.get("vSolInBondingCurve")
    v_tok = event.get("vTokensInBondingCurve")
    if v_sol is None or v_tok is None:
        return None
    try:
        v_sol_f = float(v_sol)
        v_tok_f = float(v_tok)
    except (TypeError, ValueError):
        return None
    if v_tok_f <= 0:
        return None
    return v_sol_f / v_tok_f


def classify_event(payload: dict[str, Any]) -> str:
    tx_type = payload.get("txType")
    if tx_type == "create":
        return "create"
    if tx_type in ("buy", "sell"):
        return "trade"
    if tx_type == "migrate" or payload.get("pool") == "pump-amm" and "txType" not in payload:
        return "migrate"
    if "message" in payload or "errors" in payload or payload.get("type") in ("subscribed", "unsubscribed"):
        return "service"
    return "unknown"


async def run_recon(
    provider: str,
    api_key: str | None,
    duration_sec: int,
    max_tracked_tokens: int,
    min_watch_sec: float,
    output_path: Path,
) -> ReconStats:
    base_url = ENDPOINTS[provider]
    ws_url = f"{base_url}?api-key={api_key}" if api_key else base_url

    output_path.parent.mkdir(parents=True, exist_ok=True)
    stats = ReconStats()
    active_slots: deque[WatchSlot] = deque()
    deadline = time.monotonic() + duration_sec
    last_report_ts = time.monotonic()

    print(f"[INIT] Провайдер: {provider} ({base_url})")
    print(f"[INIT] Длительность теста: {duration_sec} сек | Окно токенов для сделок: {max_tracked_tokens}")
    print(f"[INIT] Запись сырых событий в: {output_path}\n")

    with output_path.open("a", encoding="utf-8", buffering=1) as out_file:
        while time.monotonic() < deadline:
            try:
                async with websockets.connect(ws_url, ping_interval=20, ping_timeout=20) as ws:
                    # 1. Подписка на новые токены (бесплатно везде)
                    await ws.send(json.dumps({"method": "subscribeNewToken"}))
                    # На PumpPortal дополнительно слушаем миграции на PumpSwap
                    if provider == "pumpportal":
                        await ws.send(json.dumps({"method": "subscribeMigration"}))

                    # Если был реконнект, восстанавливаем подписки на активные токены одним сообщением
                    if active_slots and max_tracked_tokens > 0:
                        keys = [slot.mint for slot in active_slots]
                        await ws.send(json.dumps({"method": "subscribeTokenTrade", "keys": keys}))

                    while time.monotonic() < deadline:
                        remaining = max(1.0, min(30.0, deadline - time.monotonic()))
                        try:
                            raw_msg = await asyncio.wait_for(ws.recv(), timeout=remaining)
                        except asyncio.TimeoutError:
                            if time.monotonic() >= deadline:
                                break
                            # 30 секунд полной тишины — признак зависшего сокета
                            stats.anomalies["silent_socket_timeout_30s"] += 1
                            gap_record = {
                                "_meta_type": "connection_gap",
                                "_ingested_at_ms": utc_now_ms(),
                                "reason": "30s_recv_timeout",
                            }
                            out_file.write(json.dumps(gap_record, ensure_ascii=False) + "\n")
                            print("[WARN] 30 сек без данных — переоткрываем сокет...")
                            break

                        ingested_ms = utc_now_ms()
                        now_mono = time.monotonic()

                        try:
                            event = json.loads(raw_msg)
                        except json.JSONDecodeError:
                            stats.anomalies["malformed_json"] += 1
                            continue

                        if not isinstance(event, dict):
                            stats.anomalies["non_dict_payload"] += 1
                            continue

                        event_kind = classify_event(event)
                        stats.counts[event_kind] += 1
                        if event_kind in stats.field_keys_by_type:
                            stats.field_keys_by_type[event_kind].update(event.keys())

                        # Проверка сигнатур на повторы (бандлы / дубликаты стрима)
                        sig = event.get("signature")
                        if sig:
                            stats.seen_signatures[sig] += 1
                            if stats.seen_signatures[sig] > 1:
                                stats.anomalies["repeated_signature"] += 1

                        spot_price = safe_spot_price_sol(event)
                        if event_kind in ("create", "trade") and spot_price is None:
                            stats.anomalies["missing_or_zero_reserves"] += 1

                        # Логика обработки создания новой монеты и ротации подписок на сделки
                        if event_kind == "create":
                            mint = event.get("mint")
                            creator = event.get("traderPublicKey", "")
                            if mint:
                                slot_obj = WatchSlot(
                                    mint=mint,
                                    creator=creator,
                                    created_at_monotonic=now_mono,
                                    created_at_ms=ingested_ms,
                                )
                                stats.seen_creates[mint] = slot_obj

                                # Ротация окна отслеживаемых монет с защитой от спама управляющими командами
                                if max_tracked_tokens > 0:
                                    if len(active_slots) < max_tracked_tokens:
                                        active_slots.append(slot_obj)
                                        await ws.send(
                                            json.dumps({"method": "subscribeTokenTrade", "keys": [mint]})
                                        )
                                    elif (now_mono - active_slots[0].created_at_monotonic) >= min_watch_sec:
                                        expired = active_slots.popleft()
                                        await ws.send(
                                            json.dumps({"method": "unsubscribeTokenTrade", "keys": [expired.mint]})
                                        )
                                        active_slots.append(slot_obj)
                                        await ws.send(
                                            json.dumps({"method": "subscribeTokenTrade", "keys": [mint]})
                                        )

                        # Логика проверки аномалий и ранних снайперов на сделках
                        elif event_kind == "trade":
                            mint = event.get("mint")
                            trader = event.get("traderPublicKey")
                            tx_side = event.get("txType")
                            stats.counts[f"trade_{tx_side}"] += 1

                            if mint and mint not in stats.seen_creates:
                                stats.anomalies["orphan_trade_before_create"] += 1
                            elif mint in stats.seen_creates:
                                origin = stats.seen_creates[mint]
                                delta_ms = ingested_ms - origin.created_at_ms
                                # Покупка не от создателя в первые 2 секунды после минта — кандидат в снайпер-бандл
                                if tx_side == "buy" and trader != origin.creator and delta_ms <= 2000:
                                    stats.anomalies["early_sniper_buy_le_2s"] += 1

                        # Обогащаем сырую запись техническими полями коллектора и пишем в JSONL
                        record = {
                            "_ingested_at_ms": ingested_ms,
                            "_provider": provider,
                            "_event_kind": event_kind,
                            "_calc_price_sol": spot_price,
                            "payload": event,
                        }
                        out_file.write(json.dumps(record, ensure_ascii=False) + "\n")

                        # Живой пульс в консоль каждые 5 секунд
                        if (now_mono - last_report_ts) >= 5.0:
                            elapsed = int(now_mono - stats.started_at)
                            print(
                                f"[{elapsed:>3}s] creates={stats.counts['create']} | "
                                f"trades={stats.counts['trade']} (buy={stats.counts['trade_buy']}, sell={stats.counts['trade_sell']}) | "
                                f"migrates={stats.counts['migrate']} | "
                                f"watching={len(active_slots)} tokens | "
                                f"early_snipes={stats.anomalies['early_sniper_buy_le_2s']}"
                            )
                            last_report_ts = now_mono

            except websockets.ConnectionClosed as exc:
                stats.anomalies["ws_connection_closed"] += 1
                gap_record = {
                    "_meta_type": "connection_gap",
                    "_ingested_at_ms": utc_now_ms(),
                    "reason": f"closed_{exc.code}",
                }
                out_file.write(json.dumps(gap_record, ensure_ascii=False) + "\n")
                print(f"[WARN] Сокет закрыт (code={exc.code}). Реконнект через 3 сек...")
                await asyncio.sleep(3)
            except Exception as exc:
                stats.anomalies["unexpected_error"] += 1
                print(f"[ERROR] Сбой соединения: {exc}. Реконнект через 5 сек...")
                await asyncio.sleep(5)

    return stats


def print_summary(stats: ReconStats) -> None:
    elapsed = max(1.0, time.monotonic() - stats.started_at)
    total_events = sum(stats.counts.values())
    print("\n" + "=" * 65)
    print(f"ИТОГИ РАЗВЕДКИ ПОТОКА ({elapsed:.1f} сек | ~{total_events / elapsed:.2f} событий/сек)")
    print("=" * 65)

    print("\n1. Счетчики по типам событий:")
    for key, val in stats.counts.items():
        print(f"   - {key}: {val}")

    print("\n2. Обнаруженные поля JSON по типам (для DDL схемы ClickHouse):")
    for kind, keys in stats.field_keys_by_type.items():
        if keys:
            print(f"   - [{kind}]: {', '.join(sorted(keys))}")

    print("\n3. Детектор аномалий и ранних паттернов:")
    if not stats.anomalies:
        print("   - Аномалий не зафиксировано")
    else:
        for key, val in stats.anomalies.items():
            print(f"   - {key}: {val}")
    print("=" * 65)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Pump.fun WebSocket Reconnaissance Collector")
    parser.add_argument("--provider", choices=["pumpdev", "pumpportal"], default="pumpdev")
    parser.add_argument("--api-key", default=None, help="Опциональный API-ключ провайдера")
    parser.add_argument("--duration", type=int, default=120, help="Длительность сбора в секундах")
    parser.add_argument(
        "--max-tokens",
        type=int,
        default=5,
        help="Сколько новых токенов одновременно слушать по сделкам (5 для PumpDev без ключа, 0 для PumpPortal без ключа)",
    )
    parser.add_argument("--min-watch-sec", type=float, default=20.0, help="Минимум секунд наблюдения за новым токеном")
    parser.add_argument("--out", type=Path, default=Path("data/raw/recon_events.jsonl"))
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    # На PumpPortal без платного ключа отключаем подписку на сделки, чтобы не ловить ошибки авторизации
    effective_max_tokens = 0 if (args.provider == "pumpportal" and not args.api_key) else args.max_tokens
    if args.provider == "pumpportal" and not args.api_key and args.max_tokens > 0:
        print("[INFO] PumpPortal запущен без API-ключа: собираем только бесплатные create и migrate события.")

    try:
        final_stats = asyncio.run(
            run_recon(
                provider=args.provider,
                api_key=args.api_key,
                duration_sec=args.duration,
                max_tracked_tokens=effective_max_tokens,
                min_watch_sec=args.min_watch_sec,
                output_path=args.out,
            )
        )
        print_summary(final_stats)
    except KeyboardInterrupt:
        print("\n[STOP] Остановлено пользователем.")