CREATE DATABASE IF NOT EXISTS pumpfun;

-- ============================================================================
-- 1. ШЛЮЗ ЧТЕНИЯ ИЗ REDPANDA + КАРАНТИН ОШИБОК (DLQ)
-- ============================================================================
CREATE TABLE IF NOT EXISTS pumpfun.kafka_pump_events
(
    ingested_at_ms            Int64,
    provider                  String,
    event_kind                String,
    tx_type                   String,
    signature                 String,
    mint                      String,
    trader_public_key         String,
    bonding_curve_key         String,
    token_amount              Float64,
    sol_amount                Float64,
    quote_mint                String,
    quote_amount              Float64,
    quote_decimals            UInt8,
    v_sol_in_bonding_curve    Float64,
    v_tokens_in_bonding_curve Float64,
    v_quote_in_bonding_curve  Float64,
    market_cap_sol            Float64,
    market_cap_quote          Float64,
    spot_price_sol            Float64,
    name                      String,
    symbol                    String,
    uri                       String,
    token_program             String,
    is_mayhem_mode            UInt8,
    is_cashback_enabled       UInt8,
    is_holder_reward          UInt8
)
ENGINE = Kafka
SETTINGS
    kafka_broker_list = 'redpanda:9092',
    kafka_topic_list = 'pump_events',
    kafka_group_name = 'ch_pump_ingestor_v1',
    kafka_format = 'JSONEachRow',
    kafka_num_consumers = 1,
    kafka_flush_interval_ms = 2000,
    kafka_handle_error_mode = 'stream';

CREATE TABLE IF NOT EXISTS pumpfun.kafka_dlq_errors
(
    failed_at   DateTime('UTC') DEFAULT now('UTC'),
    topic       String,
    partition   UInt64,
    offset      UInt64,
    error_text  String,
    raw_message String
)
ENGINE = MergeTree
ORDER BY (failed_at, topic, partition, offset)
TTL failed_at + INTERVAL 14 DAY;

CREATE MATERIALIZED VIEW IF NOT EXISTS pumpfun.mv_kafka_dlq
TO pumpfun.kafka_dlq_errors
AS
SELECT
    now('UTC') AS failed_at,
    toString(_topic) AS topic,
    toUInt64(_partition) AS partition,
    toUInt64(_offset) AS offset,
    _error AS error_text,
    _raw_message AS raw_message
FROM pumpfun.kafka_pump_events
WHERE length(_error) > 0;

-- ============================================================================
-- 2. СЛОЙ BRONZE: СЫРЫЕ НОРМАЛИЗОВАННЫЕ СОБЫТИЯ (ЕДИНЫЙ ИСТОЧНИК ПРАВДЫ)
-- ============================================================================
CREATE TABLE IF NOT EXISTS pumpfun.raw_pump_events
(
    event_time                DateTime64(3, 'UTC'),
    ingested_at_ms            Int64,
    provider                  LowCardinality(String),
    event_kind                LowCardinality(String),
    tx_type                   LowCardinality(String),
    signature                 String,
    mint                      String,
    trader_public_key         String,
    bonding_curve_key         String,
    token_amount              Float64,
    sol_amount                Float64,
    quote_mint                LowCardinality(String),
    quote_amount              Float64,
    quote_decimals            UInt8,
    v_sol_in_bonding_curve    Float64,
    v_tokens_in_bonding_curve Float64,
    v_quote_in_bonding_curve  Float64,
    market_cap_sol            Float64,
    market_cap_quote          Float64,
    spot_price_sol            Float64,
    name                      String,
    symbol                    String,
    uri                       String,
    token_program             LowCardinality(String),
    is_mayhem_mode            UInt8,
    is_cashback_enabled       UInt8,
    is_holder_reward          UInt8
)
ENGINE = MergeTree
PARTITION BY toYYYYMMDD(event_time)
ORDER BY (mint, event_time, signature)
TTL toDateTime(event_time) + INTERVAL 30 DAY;

CREATE MATERIALIZED VIEW IF NOT EXISTS pumpfun.mv_kafka_to_raw
TO pumpfun.raw_pump_events
AS
SELECT
    fromUnixTimestamp64Milli(ingested_at_ms, 'UTC') AS event_time,
    ingested_at_ms,
    provider,
    event_kind,
    tx_type,
    signature,
    mint,
    trader_public_key,
    bonding_curve_key,
    token_amount,
    sol_amount,
    quote_mint,
    quote_amount,
    quote_decimals,
    v_sol_in_bonding_curve,
    v_tokens_in_bonding_curve,
    v_quote_in_bonding_curve,
    market_cap_sol,
    market_cap_quote,
    spot_price_sol,
    name,
    symbol,
    uri,
    token_program,
    is_mayhem_mode,
    is_cashback_enabled,
    is_holder_reward
FROM pumpfun.kafka_pump_events
WHERE length(_error) = 0 AND length(mint) > 0;

-- ============================================================================
-- 3. СЛОЙ SILVER: РЕЕСТР СОЗДАННЫХ МОНЕТ И ИХ ДЕВОВ
-- ============================================================================
CREATE TABLE IF NOT EXISTS pumpfun.tokens_registry
(
    mint                String,
    creator             String,
    bonding_curve_key   String,
    name                String,
    symbol              String,
    uri                 String,
    token_program       LowCardinality(String),
    quote_mint          LowCardinality(String),
    initial_buy_tokens  Float64,
    initial_sol_amount  Float64,
    initial_mcap_sol    Float64,
    is_mayhem_mode      UInt8,
    is_cashback_enabled UInt8,
    is_holder_reward    UInt8,
    created_at          DateTime64(3, 'UTC'),
    create_signature    String
)
ENGINE = ReplacingMergeTree(created_at)
ORDER BY (mint);

CREATE MATERIALIZED VIEW IF NOT EXISTS pumpfun.mv_tokens_registry
TO pumpfun.tokens_registry
AS
SELECT
    mint,
    trader_public_key AS creator,
    bonding_curve_key,
    name,
    symbol,
    uri,
    token_program,
    quote_mint,
    token_amount AS initial_buy_tokens,
    sol_amount AS initial_sol_amount,
    market_cap_sol AS initial_mcap_sol,
    is_mayhem_mode,
    is_cashback_enabled,
    is_holder_reward,
    event_time AS created_at,
    signature AS create_signature
FROM pumpfun.raw_pump_events
WHERE event_kind = 'create';

-- ============================================================================
-- 4. СЛОЙ GOLD: ЕЖЕСЕКУНДНЫЙ ПУЛЬС РЫНКА (TTL 48 ЧАСОВ)
-- ============================================================================
CREATE TABLE IF NOT EXISTS pumpfun.metrics_1s
(
    sec_bucket           DateTime('UTC'),
    trades_count         SimpleAggregateFunction(sum, UInt64),
    buys_count           SimpleAggregateFunction(sum, UInt64),
    sells_count          SimpleAggregateFunction(sum, UInt64),
    creates_count        SimpleAggregateFunction(sum, UInt64),
    migrates_count       SimpleAggregateFunction(sum, UInt64),
    volume_sol           SimpleAggregateFunction(sum, Float64),
    active_mints_state   AggregateFunction(uniq, String),
    active_wallets_state AggregateFunction(uniq, String)
)
ENGINE = AggregatingMergeTree
PARTITION BY toYYYYMMDD(sec_bucket)
ORDER BY (sec_bucket)
TTL sec_bucket + INTERVAL 48 HOUR;

CREATE MATERIALIZED VIEW IF NOT EXISTS pumpfun.mv_metrics_1s
TO pumpfun.metrics_1s
AS
SELECT
    toDateTime(intDiv(ingested_at_ms, 1000), 'UTC') AS sec_bucket,
    toUInt64(countIf(event_kind = 'trade')) AS trades_count,
    toUInt64(countIf(tx_type = 'buy')) AS buys_count,
    toUInt64(countIf(tx_type = 'sell')) AS sells_count,
    toUInt64(countIf(event_kind = 'create')) AS creates_count,
    toUInt64(countIf(event_kind = 'migrate')) AS migrates_count,
    sumIf(sol_amount, event_kind = 'trade') AS volume_sol,
    uniqState(mint) AS active_mints_state,
    uniqState(trader_public_key) AS active_wallets_state
FROM pumpfun.raw_pump_events
GROUP BY sec_bucket;

-- ============================================================================
-- 5. СЛОЙ GOLD: МИНУТНЫЕ СВЕЧИ (OHLCV) ДЛЯ ГРАФИКОВ СКАНЕРА МОНЕТЫ
-- ============================================================================
CREATE TABLE IF NOT EXISTS pumpfun.candles_1m
(
    mint                 String,
    min_bucket           DateTime('UTC'),
    open_state           AggregateFunction(argMin, Float64, DateTime64(3, 'UTC')),
    high_price           SimpleAggregateFunction(max, Float64),
    low_price            SimpleAggregateFunction(min, Float64),
    close_state          AggregateFunction(argMax, Float64, DateTime64(3, 'UTC')),
    volume_sol           SimpleAggregateFunction(sum, Float64),
    trades_count         SimpleAggregateFunction(sum, UInt64),
    buys_count           SimpleAggregateFunction(sum, UInt64),
    sells_count          SimpleAggregateFunction(sum, UInt64),
    unique_traders_state AggregateFunction(uniq, String)
)
ENGINE = AggregatingMergeTree
PARTITION BY toYYYYMM(min_bucket)
ORDER BY (mint, min_bucket);

CREATE MATERIALIZED VIEW IF NOT EXISTS pumpfun.mv_candles_1m
TO pumpfun.candles_1m
AS
SELECT
    mint,
    toStartOfMinute(toDateTime(intDiv(ingested_at_ms, 1000), 'UTC')) AS min_bucket,
    argMinState(spot_price_sol, event_time) AS open_state,
    max(spot_price_sol) AS high_price,
    min(spot_price_sol) AS low_price,
    argMaxState(spot_price_sol, event_time) AS close_state,
    sum(sol_amount) AS volume_sol,
    toUInt64(count()) AS trades_count,
    toUInt64(countIf(tx_type = 'buy')) AS buys_count,
    toUInt64(countIf(tx_type = 'sell')) AS sells_count,
    uniqState(trader_public_key) AS unique_traders_state
FROM pumpfun.raw_pump_events
WHERE event_kind = 'trade' AND spot_price_sol > 0
GROUP BY mint, min_bucket;

-- ============================================================================
-- 6. СЛОЙ GOLD: ЧАСОВЫЕ И ДНЕВНЫЕ ВИТРИНЫ ТОПОВ И ПРЕД-СКОРИНГА
-- ============================================================================
CREATE TABLE IF NOT EXISTS pumpfun.token_stats_1h
(
    hour_bucket          DateTime('UTC'),
    mint                 String,
    trades_count         SimpleAggregateFunction(sum, UInt64),
    buys_count           SimpleAggregateFunction(sum, UInt64),
    sells_count          SimpleAggregateFunction(sum, UInt64),
    volume_sol           SimpleAggregateFunction(sum, Float64),
    buy_volume_sol       SimpleAggregateFunction(sum, Float64),
    sell_volume_sol      SimpleAggregateFunction(sum, Float64),
    max_mcap_sol         SimpleAggregateFunction(max, Float64),
    last_mcap_sol_state  AggregateFunction(argMax, Float64, DateTime64(3, 'UTC')),
    unique_traders_state AggregateFunction(uniq, String),
    unique_buyers_state  AggregateFunction(uniqIf, String, UInt8),
    unique_sellers_state AggregateFunction(uniqIf, String, UInt8)
)
ENGINE = AggregatingMergeTree
PARTITION BY toYYYYMM(hour_bucket)
ORDER BY (hour_bucket, mint);

CREATE MATERIALIZED VIEW IF NOT EXISTS pumpfun.mv_token_stats_1h
TO pumpfun.token_stats_1h
AS
SELECT
    toStartOfHour(toDateTime(intDiv(ingested_at_ms, 1000), 'UTC')) AS hour_bucket,
    mint,
    toUInt64(count()) AS trades_count,
    toUInt64(countIf(tx_type = 'buy')) AS buys_count,
    toUInt64(countIf(tx_type = 'sell')) AS sells_count,
    sum(sol_amount) AS volume_sol,
    sumIf(sol_amount, tx_type = 'buy') AS buy_volume_sol,
    sumIf(sol_amount, tx_type = 'sell') AS sell_volume_sol,
    max(market_cap_sol) AS max_mcap_sol,
    argMaxState(market_cap_sol, event_time) AS last_mcap_sol_state,
    uniqState(trader_public_key) AS unique_traders_state,
    uniqIfState(trader_public_key, toUInt8(tx_type = 'buy')) AS unique_buyers_state,
    uniqIfState(trader_public_key, toUInt8(tx_type = 'sell')) AS unique_sellers_state
FROM pumpfun.raw_pump_events
WHERE event_kind = 'trade'
GROUP BY hour_bucket, mint;

CREATE TABLE IF NOT EXISTS pumpfun.token_stats_1d
(
    day_bucket           Date,
    mint                 String,
    trades_count         SimpleAggregateFunction(sum, UInt64),
    buys_count           SimpleAggregateFunction(sum, UInt64),
    sells_count          SimpleAggregateFunction(sum, UInt64),
    volume_sol           SimpleAggregateFunction(sum, Float64),
    buy_volume_sol       SimpleAggregateFunction(sum, Float64),
    sell_volume_sol      SimpleAggregateFunction(sum, Float64),
    max_mcap_sol         SimpleAggregateFunction(max, Float64),
    last_mcap_sol_state  AggregateFunction(argMax, Float64, DateTime64(3, 'UTC')),
    unique_traders_state AggregateFunction(uniq, String),
    unique_buyers_state  AggregateFunction(uniqIf, String, UInt8),
    unique_sellers_state AggregateFunction(uniqIf, String, UInt8)
)
ENGINE = AggregatingMergeTree
PARTITION BY toYYYYMM(day_bucket)
ORDER BY (day_bucket, mint);

CREATE MATERIALIZED VIEW IF NOT EXISTS pumpfun.mv_token_stats_1d
TO pumpfun.token_stats_1d
AS
SELECT
    toDate(toDateTime(intDiv(ingested_at_ms, 1000), 'UTC')) AS day_bucket,
    mint,
    toUInt64(count()) AS trades_count,
    toUInt64(countIf(tx_type = 'buy')) AS buys_count,
    toUInt64(countIf(tx_type = 'sell')) AS sells_count,
    sum(sol_amount) AS volume_sol,
    sumIf(sol_amount, tx_type = 'buy') AS buy_volume_sol,
    sumIf(sol_amount, tx_type = 'sell') AS sell_volume_sol,
    max(market_cap_sol) AS max_mcap_sol,
    argMaxState(market_cap_sol, event_time) AS last_mcap_sol_state,
    uniqState(trader_public_key) AS unique_traders_state,
    uniqIfState(trader_public_key, toUInt8(tx_type = 'buy')) AS unique_buyers_state,
    uniqIfState(trader_public_key, toUInt8(tx_type = 'sell')) AS unique_sellers_state
FROM pumpfun.raw_pump_events
WHERE event_kind = 'trade'
GROUP BY day_bucket, mint;