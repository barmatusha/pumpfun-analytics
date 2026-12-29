from fastapi import APIRouter, Query
from app.db import get_ch_client

router = APIRouter()


@router.get("/stream", summary="Секундный поток метрик (график активности)")
def get_metrics_stream(
    limit: int = Query(120, ge=10, le=900, description="Количество последних секундных бакетов")
) -> dict:
    """
    Возвращает последние `limit` секунд активности из витрины metrics_1s.
    Поскольку таблица работает на движке AggregatingMergeTree, используем GROUP BY
    и агрегатные комбинаторы (sum / uniqMerge), чтобы склеить неcмерженные парты.
    """
    query = """
    SELECT
        sec_bucket,
        sum(trades_count) AS trades,
        sum(buys_count) AS buys,
        sum(sells_count) AS sells,
        sum(creates_count) AS creates,
        sum(migrates_count) AS migrates,
        round(sum(volume_sol), 4) AS volume_sol,
        uniqMerge(active_mints_state) AS active_mints,
        uniqMerge(active_wallets_state) AS active_wallets
    FROM metrics_1s
    GROUP BY sec_bucket
    ORDER BY sec_bucket DESC
    LIMIT {limit:UInt32}
    """

    client = get_ch_client()
    try:
        result = client.query(query, parameters={"limit": limit})
        # Превращаем строки ответа в список словарей {колонка: значение}
        columns = result.column_names
        rows = [dict(zip(columns, row)) for row in result.result_rows]

        # Разворачиваем список по возрастанию времени (слева направо для графиков на фронтенде)
        rows.reverse()
        return {"count": len(rows), "items": rows}
    finally:
        client.close()


@router.get("/summary", summary="Общая сводка KPI для карточек дашборда")
def get_overview_summary() -> dict:
    """
    Собирает верхнеуровневые счетчики по всей базе:
    объем событий, число токенов, высокорисковые токены и подозрительные девы.
    """
    client = get_ch_client()
    try:
        # 1. Статистика по сырым событиям и времени последней записи
        raw_stats = client.query("""
            SELECT
                count() AS total_events,
                max(event_time) AS last_event_time
            FROM raw_pump_events
        """).result_rows[0]

        # 2. Сколько уникальных токенов зарегистрировано (с FINAL для ReplacingMergeTree)
        tokens_count = client.query(
            "SELECT count() FROM tokens_registry FINAL"
        ).result_rows[0][0]

        # 3. Токены со скорингом риска (всего и high/critical)
        risk_stats = client.query("""
            SELECT
                count() AS scored_tokens,
                countIf(risk_score >= 60) AS high_risk_tokens
            FROM token_risk_scores FINAL
        """).result_rows[0]

        # 4. Статистика по репутации девов и Helius-профилям финансирования
        dev_stats = client.query("""
            SELECT
                (SELECT count() FROM dev_reputation FINAL) AS total_devs,
                (SELECT count() FROM dev_reputation FINAL WHERE avg_risk_score >= 60 OR rugged_tokens_count > 0) AS flagged_devs,
                (SELECT count() FROM dev_funding_profiles FINAL) AS enriched_devs
        """).result_rows[0]

        return {
            "total_events": raw_stats[0],
            "last_event_time": raw_stats[1],
            "registered_tokens": tokens_count,
            "scored_tokens": risk_stats[0],
            "high_risk_tokens": risk_stats[1],
            "total_devs": dev_stats[0],
            "flagged_devs": dev_stats[1],
            "helius_enriched_devs": dev_stats[2],
        }
    finally:
        client.close()