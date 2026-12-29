from typing import Optional
from fastapi import APIRouter, Query
from app.db import get_ch_client

router = APIRouter()


@router.get("/suspicious", summary="Репутация создателей токенов + профили финансирования Helius")
def get_suspicious_devs(
    min_risk_score: float = Query(0.0, ge=0.0, le=100.0, description="Минимальный средний риск-скор дева"),
    dev_label: Optional[str] = Query(None, description="Фильтр по метке дева (dev_label)"),
    only_enriched: bool = Query(False, description="Показывать только обогащенных через Helius RPC"),
    limit: int = Query(50, ge=1, le=200),
) -> dict:
    """
    Объединяет витрину dev_reputation (ReplacingMergeTree) с ончейн-обогащением
    dev_funding_profiles (Helius RPC) по адресу создателя (`creator`).
    Важно: в ClickHouse алиас таблицы (`AS d`) ставится строго ПЕРЕД `FINAL`.
    """
    query = """
    SELECT
        d.creator AS creator,
        toString(d.dev_label) AS dev_label,
        d.tokens_launched AS tokens_launched,
        d.migrated_count AS migrated_count,
        d.bundled_tokens_count AS bundled_tokens_count,
        d.wash_tokens_count AS wash_tokens_count,
        d.rugged_tokens_count AS rugged_tokens_count,
        d.top_tokens_count AS top_tokens_count,
        round(d.total_volume_sol, 4) AS total_volume_sol,
        round(d.max_token_mcap_sol, 2) AS max_token_mcap_sol,
        round(d.avg_risk_score, 2) AS avg_risk_score,
        d.computed_at AS computed_at,
        nullIf(f.funding_source, '') AS funding_source,
        nullIf(f.funding_tx_signature, '') AS funding_tx_signature,
        round(f.funding_sol, 4) AS funding_sol,
        f.first_seen_at AS first_seen_at,
        nullIf(f.rpc_status, '') AS rpc_status,
        if(f.creator != '', toNullable(f.enriched_at), NULL) AS enriched_at
    FROM dev_reputation AS d FINAL
    LEFT JOIN (
        SELECT
            creator,
            funding_source,
            funding_tx_signature,
            funding_sol,
            first_seen_at,
            toString(rpc_status) AS rpc_status,
            enriched_at
        FROM dev_funding_profiles FINAL
    ) AS f ON d.creator = f.creator
    WHERE d.avg_risk_score >= {min_risk_score:Float64}
      AND ({dev_label:Nullable(String)} IS NULL OR lower(toString(d.dev_label)) = lower({dev_label:Nullable(String)}))
      AND ({only_enriched:UInt8} = 0 OR f.funding_source != '')
    ORDER BY d.avg_risk_score DESC, d.tokens_launched DESC, d.total_volume_sol DESC
    LIMIT {limit:UInt32}
    """

    client = get_ch_client()
    try:
        result = client.query(
            query,
            parameters={
                "min_risk_score": min_risk_score,
                "dev_label": dev_label,
                "only_enriched": 1 if only_enriched else 0,
                "limit": limit,
            },
        )
        columns = result.column_names
        items = [dict(zip(columns, row)) for row in result.result_rows]
        return {"count": len(items), "items": items}
    finally:
        client.close()


@router.get("/clusters", summary="Кластеры кошельков-доноров (общие источники финансирования девов)")
def get_funding_clusters(
    min_devs: int = Query(1, ge=1, le=100, description="Минимум девов на один кошелек-источник"),
    limit: int = Query(30, ge=1, le=100),
) -> dict:
    """
    Группирует профили из dev_funding_profiles по адресу донора (`funding_source`).
    Позволяет находить кластеры/фермы девов, профинансированных из одного кошелька.
    """
    query = """
    SELECT
        funding_source,
        count() AS funded_devs_count,
        round(sum(funding_sol), 4) AS total_funded_sol,
        round(avg(avg_risk_score), 2) AS cluster_avg_risk_score,
        groupArray(10)(creator) AS sample_creators,
        max(enriched_at) AS last_enriched_at
    FROM dev_funding_profiles FINAL
    WHERE funding_source != ''
    GROUP BY funding_source
    HAVING funded_devs_count >= {min_devs:UInt32}
    ORDER BY funded_devs_count DESC, cluster_avg_risk_score DESC
    LIMIT {limit:UInt32}
    """

    client = get_ch_client()
    try:
        result = client.query(query, parameters={"min_devs": min_devs, "limit": limit})
        columns = result.column_names
        items = [dict(zip(columns, row)) for row in result.result_rows]
        return {"count": len(items), "items": items}
    finally:
        client.close()