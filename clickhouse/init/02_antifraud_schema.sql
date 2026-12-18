-- ============================================================================
-- 7. АНТИФРОД-ВИТРИНА РИСКА МОНЕТ (ЗАПОЛНЯЕТСЯ PYSPARK)
-- ============================================================================
CREATE TABLE IF NOT EXISTS pumpfun.token_risk_scores
(
    mint                 String,
    symbol               String,
    creator              String,
    is_mayhem_mode       Int32,
    total_trades         Int64,
    unique_traders       Int64,
    trades_per_wallet    Float64,
    total_volume_sol     Float64,
    net_inflow_sol       Float64,
    peak_mcap_sol        Float64,
    latest_mcap_sol      Float64,
    mcap_drawdown_ratio  Float64,
    sniper_wallets_2s    Int64,
    sniper_volume_sol_2s Float64,
    dev_tokens_launched  Int64,
    dev_rugged_count     Int64,
    flag_sniper_bundle   Int32,
    flag_wash_trading    Int32,
    flag_rug_pull        Int32,
    flag_serial_dev      Int32,
    risk_score           Int32,
    risk_level           LowCardinality(String),
    risk_reasons         String,
    computed_at          DateTime64(3, 'UTC')
)
ENGINE = ReplacingMergeTree(computed_at)
ORDER BY (mint);

-- ============================================================================
-- 8. РЕЕСТР РЕПУТАЦИИ ДЕВОВ И "ФАБРИК" (ЗАПОЛНЯЕТСЯ PYSPARK)
-- ============================================================================
CREATE TABLE IF NOT EXISTS pumpfun.dev_reputation
(
    creator              String,
    tokens_launched      Int64,
    migrated_count       Int64,
    bundled_tokens_count Int64,
    wash_tokens_count    Int64,
    rugged_tokens_count  Int64,
    top_tokens_count     Int64,
    total_volume_sol     Float64,
    max_token_mcap_sol   Float64,
    avg_risk_score       Float64,
    dev_label            LowCardinality(String),
    computed_at          DateTime64(3, 'UTC')
)
ENGINE = ReplacingMergeTree(computed_at)
ORDER BY (creator);