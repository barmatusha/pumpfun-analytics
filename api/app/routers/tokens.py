from typing import Optional
from fastapi import APIRouter, Query
from app.db import get_ch_client

router = APIRouter()


@router.get("/top", summary="Топ токенов по объему торгов с метаданными и риск-скором")
def get_top_tokens(
    hours: int = Query(24, ge=1, le=168, description="Окно агрегации в часах от последнего бакета"),
    limit: int = Query(25, ge=1, le=100, description="Сколько токенов вернуть"),
) -> dict:
    """
    Агрегирует показатели токенов из token_stats_1h за последние `hours` часов
    относительно самой свежей записи в витрине, обогащая результат именем/символом
    из tokens_registry и оценкой риска из token_risk_scores.
    """
    query = """
    WITH (SELECT max(hour_bucket) FROM token_stats_1h) AS latest_hour
    SELECT
        s.mint AS mint,
        any(r.symbol) AS symbol,
        any(r.name) AS name,
        any(r.creator) AS creator,
        sum(s.trades_count) AS trades,
        sum(s.buys_count) AS buys,
        sum(s.sells_count) AS sells,
        round(sum(s.volume_sol), 4) AS volume_sol,
        round(sum(s.buy_volume_sol), 4) AS buy_volume_sol,
        round(sum(s.sell_volume_sol), 4) AS sell_volume_sol,
        round(max(s.max_mcap_sol), 2) AS max_mcap_sol,
        round(argMaxMerge(s.last_mcap_sol_state), 2) AS last_mcap_sol,
        uniqMerge(s.unique_traders_state) AS unique_traders,
        any(rs.risk_score) AS risk_score,
        any(rs.risk_level) AS risk_level
    FROM token_stats_1h AS s
    LEFT JOIN (
        SELECT mint, symbol, name, creator
        FROM tokens_registry FINAL
    ) AS r ON s.mint = r.mint
    LEFT JOIN (
        SELECT mint, risk_score, risk_level
        FROM token_risk_scores FINAL
    ) AS rs ON s.mint = rs.mint
    WHERE s.hour_bucket >= latest_hour - toIntervalHour({hours:UInt32})
    GROUP BY s.mint
    ORDER BY volume_sol DESC
    LIMIT {limit:UInt32}
    """

    client = get_ch_client()
    try:
        result = client.query(query, parameters={"hours": hours, "limit": limit})
        columns = result.column_names
        items = [dict(zip(columns, row)) for row in result.result_rows]
        return {"hours_window": hours, "count": len(items), "items": items}
    finally:
        client.close()


@router.get("/risks", summary="Список токенов из витрины антифрод-скоринга")
def get_token_risks(
    min_score: int = Query(0, ge=0, le=100, description="Минимальный risk_score"),
    risk_level: Optional[str] = Query(None, description="Фильтр по уровню риска (например, HIGH / CRITICAL)"),
    limit: int = Query(50, ge=1, le=200),
) -> dict:
    """
    Возвращает детальный скоринг токенов из token_risk_scores FINAL:
    снайперские бандлы, вош-трейдинг, просадка капы (rug pull) и флаги серийного дева.
    """
    query = """
    SELECT
        mint,
        symbol,
        creator,
        total_trades,
        unique_traders,
        round(trades_per_wallet, 2) AS trades_per_wallet,
        round(total_volume_sol, 4) AS total_volume_sol,
        round(net_inflow_sol, 4) AS net_inflow_sol,
        round(peak_mcap_sol, 2) AS peak_mcap_sol,
        round(latest_mcap_sol, 2) AS latest_mcap_sol,
        round(mcap_drawdown_ratio, 4) AS mcap_drawdown_ratio,
        sniper_wallets_2s,
        round(sniper_volume_sol_2s, 4) AS sniper_volume_sol_2s,
        flag_sniper_bundle,
        flag_wash_trading,
        flag_rug_pull,
        flag_serial_dev,
        risk_score,
        risk_level,
        risk_reasons,
        computed_at
    FROM token_risk_scores FINAL
    WHERE risk_score >= {min_score:Int32}
      AND ({risk_level:Nullable(String)} IS NULL OR lower(risk_level) = lower({risk_level:Nullable(String)}))
    ORDER BY risk_score DESC, total_volume_sol DESC
    LIMIT {limit:UInt32}
    """

    client = get_ch_client()
    try:
        result = client.query(
            query,
            parameters={"min_score": min_score, "risk_level": risk_level, "limit": limit},
        )
        columns = result.column_names
        items = [dict(zip(columns, row)) for row in result.result_rows]
        return {"count": len(items), "items": items}
    finally:
        client.close()


@router.get("/{mint}/candles", summary="Минутные OHLCV-свечи для конкретного токена")
def get_token_candles(
    mint: str,
    limit: int = Query(120, ge=5, le=1440, description="Количество минутных свечей"),
) -> dict:
    """
    Читает минутные свечи из candles_1m (AggregatingMergeTree).
    argMinMerge / argMaxMerge извлекают точную цену открытия и закрытия минуты.
    """
    query = """
    SELECT
        min_bucket,
        argMinMerge(open_state) AS open,
        max(high_price) AS high,
        min(low_price) AS low,
        argMaxMerge(close_state) AS close,
        round(sum(volume_sol), 4) AS volume_sol,
        sum(trades_count) AS trades,
        sum(buys_count) AS buys,
        sum(sells_count) AS sells,
        uniqMerge(unique_traders_state) AS unique_traders
    FROM candles_1m
    WHERE mint = {mint:String}
    GROUP BY mint, min_bucket
    ORDER BY min_bucket DESC
    LIMIT {limit:UInt32}
    """

    client = get_ch_client()
    try:
        result = client.query(query, parameters={"mint": mint, "limit": limit})
        columns = result.column_names
        items = [dict(zip(columns, row)) for row in result.result_rows]
        items.reverse()  # Хронологический порядок для свечного графика
        return {"mint": mint, "count": len(items), "items": items}
    finally:
        client.close()