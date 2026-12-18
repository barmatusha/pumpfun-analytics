import argparse
import os
import sys
from pathlib import Path

import clickhouse_connect
from dotenv import load_dotenv
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

load_dotenv()

# Привязываем воркеры Spark к текущему .venv (защита от сбоев сокетов на Windows/macOS)
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

CLICKHOUSE_JDBC_PACKAGE = "com.clickhouse:clickhouse-jdbc-all:0.9.9"
CLICKHOUSE_JDBC_DRIVER = "com.clickhouse.jdbc.ClickHouseDriver"


def ensure_antifraud_tables(host: str, port: int, db: str, user: str, password: str) -> None:
    """Накатывает DDL таблиц антифрода в работающий ClickHouse без сброса томов."""
    sql_path = Path(__file__).resolve().parent.parent / "clickhouse" / "init" / "02_antifraud_schema.sql"
    client = clickhouse_connect.get_client(host=host, port=port, username=user, password=password, database=db)
    raw_sql = sql_path.read_text(encoding="utf-8")
    for statement in raw_sql.split(";"):
        clean_stmt = "\n".join(
            line for line in statement.splitlines() if not line.strip().startswith("--")
        ).strip()
        if clean_stmt:
            client.command(clean_stmt)
    client.close()


def create_spark_session() -> SparkSession:
    return (
        SparkSession.builder.appName("PumpFunAntifraudScoring")
        .master("local[*]")
        .config("spark.jars.packages", CLICKHOUSE_JDBC_PACKAGE)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )


def compute_antifraud_frames(raw_df: DataFrame, registry_df: DataFrame) -> tuple[DataFrame, DataFrame]:
    """
    Чистая PySpark-трансформация: принимает сырые события и реестр монет,
    возвращает (token_risk_scores_df, dev_reputation_df).
    """
    trades_df = raw_df.filter(F.col("event_kind") == "trade")
    migrates_df = (
        raw_df.filter(F.col("event_kind") == "migrate")
        .select("mint")
        .distinct()
        .withColumn("is_migrated", F.lit(1))
    )

    # Фолбэк метаданных из raw_df на случай, если create прилетел в том же батче
    creates_fallback_df = (
        raw_df.filter(F.col("event_kind") == "create")
        .groupBy("mint")
        .agg(
            F.first("trader_public_key", ignorenulls=True).alias("raw_creator"),
            F.first("symbol", ignorenulls=True).alias("raw_symbol"),
            F.min("ingested_at_ms").alias("raw_created_ms"),
            F.max("is_mayhem_mode").alias("raw_mayhem"),
        )
    )

    all_mints_df = raw_df.select("mint").union(registry_df.select("mint")).distinct()

    tokens_base_df = (
        all_mints_df.join(registry_df, on="mint", how="left")
        .join(creates_fallback_df, on="mint", how="left")
        .join(migrates_df, on="mint", how="left")
        .select(
            F.col("mint"),
            F.coalesce(F.nullif(F.col("reg_symbol"), F.lit("")), F.col("raw_symbol"), F.lit("")).alias("symbol"),
            F.coalesce(F.nullif(F.col("creator"), F.lit("")), F.col("raw_creator"), F.lit("")).alias("creator"),
            F.coalesce(F.col("created_at_ms"), F.col("raw_created_ms")).alias("created_at_ms"),
            F.coalesce(F.col("reg_mayhem_mode"), F.col("raw_mayhem"), F.lit(0)).cast("int").alias("is_mayhem_mode"),
            F.coalesce(F.col("initial_mcap_sol"), F.lit(0.0)).alias("initial_mcap_sol"),
            F.coalesce(F.col("is_migrated"), F.lit(0)).alias("is_migrated"),
        )
    )

    # 1. Агрегаты торговой динамики и просадки Market Cap
    trade_stats_df = trades_df.groupBy("mint").agg(
        F.count("*").cast("long").alias("total_trades"),
        F.countDistinct("trader_public_key").cast("long").alias("unique_traders"),
        F.sum("sol_amount").alias("total_volume_sol"),
        F.sum(F.when(F.col("tx_type") == "buy", F.col("sol_amount")).otherwise(F.lit(0.0))).alias("buy_vol_sol"),
        F.sum(F.when(F.col("tx_type") == "sell", F.col("sol_amount")).otherwise(F.lit(0.0))).alias("sell_vol_sol"),
        F.max("market_cap_sol").alias("trade_peak_mcap_sol"),
        F.max_by("market_cap_sol", "ingested_at_ms").alias("trade_latest_mcap_sol"),
    )

    # 2. Детектор снайпер-бандлов в первые 2.5 сек от минта (с допуском -500 мс на рассинхрон пакетов)
    snipers_df = (
        trades_df.filter(F.col("tx_type") == "buy")
        .join(tokens_base_df.select("mint", "creator", "created_at_ms"), on="mint", how="inner")
        .filter(
            F.col("created_at_ms").isNotNull()
            & (F.col("trader_public_key") != F.col("creator"))
            & ((F.col("ingested_at_ms") - F.col("created_at_ms")).between(-500, 2500))
        )
        .groupBy("mint")
        .agg(
            F.countDistinct("trader_public_key").cast("long").alias("sniper_wallets_2s"),
            F.sum("sol_amount").alias("sniper_volume_sol_2s"),
        )
    )

    # 3. Собираем метрики уровня токена и выставляем первичные флаги
    enriched_df = (
        tokens_base_df.join(trade_stats_df, on="mint", how="left")
        .join(snipers_df, on="mint", how="left")
        .fillna(
            {
                "total_trades": 0,
                "unique_traders": 0,
                "total_volume_sol": 0.0,
                "buy_vol_sol": 0.0,
                "sell_vol_sol": 0.0,
                "sniper_wallets_2s": 0,
                "sniper_volume_sol_2s": 0.0,
            }
        )
        .withColumn(
            "trades_per_wallet",
            F.when(F.col("unique_traders") > 0, F.round(F.col("total_trades") / F.col("unique_traders"), 3)).otherwise(
                F.lit(0.0)
            ),
        )
        .withColumn("net_inflow_sol", F.round(F.col("buy_vol_sol") - F.col("sell_vol_sol"), 4))
        .withColumn(
            "peak_mcap_sol",
            F.greatest(F.coalesce(F.col("trade_peak_mcap_sol"), F.lit(0.0)), F.col("initial_mcap_sol")),
        )
        .withColumn(
            "latest_mcap_sol",
            F.coalesce(F.col("trade_latest_mcap_sol"), F.col("initial_mcap_sol")),
        )
        .withColumn(
            "mcap_drawdown_ratio",
            F.when(
                F.col("peak_mcap_sol") > 0,
                F.round(
                    F.greatest(F.lit(0.0), (F.col("peak_mcap_sol") - F.col("latest_mcap_sol")) / F.col("peak_mcap_sol")),
                    4,
                ),
            ).otherwise(F.lit(0.0)),
        )
    )

    flagged_tokens_df = (
        enriched_df.withColumn(
            "flag_sniper_bundle",
            F.when(
                (F.col("sniper_wallets_2s") >= 3)
                | ((F.col("sniper_wallets_2s") >= 2) & (F.col("sniper_volume_sol_2s") >= 1.5)),
                F.lit(1),
            ).otherwise(F.lit(0)),
        )
        .withColumn(
            "flag_wash_trading",
            F.when(
                (F.col("is_mayhem_mode") == 0)
                & (F.col("total_trades") >= 10)
                & (F.col("trades_per_wallet") >= 4.0)
                & (
                    F.abs(F.col("net_inflow_sol"))
                    / F.greatest(F.col("total_volume_sol"), F.lit(0.0001))
                    <= 0.20
                ),
                F.lit(1),
            ).otherwise(F.lit(0)),
        )
        .withColumn(
            "flag_rug_pull",
            F.when(
                ((F.col("total_volume_sol") >= 2.0) & (F.col("mcap_drawdown_ratio") >= 0.65))
                | ((F.col("is_mayhem_mode") == 0) & (F.col("total_volume_sol") >= 2.0) & (F.col("net_inflow_sol") <= -1.5)),
                F.lit(1),
            ).otherwise(F.lit(0)),
        )
    )

    # 4. Агрегация репутации девов и поиск серийных "фабрик"
    dev_agg_df = (
        flagged_tokens_df.filter(F.length(F.col("creator")) > 0)
        .groupBy("creator")
        .agg(
            F.countDistinct("mint").cast("long").alias("tokens_launched"),
            F.sum("is_migrated").cast("long").alias("migrated_count"),
            F.sum("flag_sniper_bundle").cast("long").alias("bundled_tokens_count"),
            F.sum("flag_wash_trading").cast("long").alias("wash_tokens_count"),
            F.sum("flag_rug_pull").cast("long").alias("rugged_tokens_count"),
            F.sum(
                F.when((F.col("total_volume_sol") >= 10.0) | (F.col("is_migrated") == 1), F.lit(1)).otherwise(F.lit(0))
            )
            .cast("long")
            .alias("top_tokens_count"),
            F.round(F.sum("total_volume_sol"), 4).alias("dev_total_volume_sol"),
            F.round(F.max("peak_mcap_sol"), 2).alias("max_token_mcap_sol"),
        )
        .withColumn(
            "dev_label",
            F.when(
                (F.col("rugged_tokens_count") >= 2)
                | (
                    (F.col("tokens_launched") >= 2)
                    & (F.col("rugged_tokens_count") >= 1)
                    & (F.col("bundled_tokens_count") >= 1)
                ),
                F.lit("serial_rugger"),
            )
            .when(
                (F.col("tokens_launched") >= 3)
                | ((F.col("tokens_launched") >= 2) & ((F.col("rugged_tokens_count") >= 1) | (F.col("bundled_tokens_count") >= 1))),
                F.lit("suspicious_factory"),
            )
            .when(
                (F.col("migrated_count") >= 1)
                | ((F.col("top_tokens_count") >= 1) & (F.col("rugged_tokens_count") == 0)),
                F.lit("top_performer"),
            )
            .otherwise(F.lit("neutral")),
        )
    )

    # 5. Финальный расчет Risk Score (0..100) и расшифровки причин для карточки токена
    now_ts = F.current_timestamp()

    token_scores_df = (
        flagged_tokens_df.join(
            dev_agg_df.select("creator", "tokens_launched", "rugged_tokens_count", "dev_label"),
            on="creator",
            how="left",
        )
        .fillna({"tokens_launched": 1, "rugged_tokens_count": 0, "dev_label": "neutral"})
        .withColumn(
            "flag_serial_dev",
            F.when(F.col("dev_label").isin("serial_rugger", "suspicious_factory"), F.lit(1)).otherwise(F.lit(0)),
        )
        .withColumn(
            "risk_score",
            F.least(
                F.lit(100),
                F.col("flag_sniper_bundle") * 30
                + F.col("flag_serial_dev") * 25
                + F.col("flag_rug_pull") * 25
                + F.col("flag_wash_trading") * 20,
            ).cast("int"),
        )
        .withColumn(
            "risk_level",
            F.when(F.col("risk_score") >= 60, F.lit("high"))
            .when(F.col("risk_score") >= 25, F.lit("medium"))
            .otherwise(F.lit("low")),
        )
        .withColumn(
            "risk_reasons",
            F.concat_ws(
                ";",
                F.when(F.col("flag_sniper_bundle") == 1, F.lit("EARLY_SNIPER_BUNDLE")),
                F.when(F.col("flag_serial_dev") == 1, F.lit("SERIAL_DEV_FACTORY")),
                F.when(F.col("flag_rug_pull") == 1, F.lit("DUMP_OR_RUG_PATTERN")),
                F.when(F.col("flag_wash_trading") == 1, F.lit("WASH_TRADING_BOTS")),
            ),
        )
        .withColumn("computed_at", now_ts)
        .select(
            "mint",
            "symbol",
            "creator",
            "is_mayhem_mode",
            "total_trades",
            "unique_traders",
            F.round("total_volume_sol", 4).alias("total_volume_sol"),
            "trades_per_wallet",
            "net_inflow_sol",
            F.round("peak_mcap_sol", 2).alias("peak_mcap_sol"),
            F.round("latest_mcap_sol", 2).alias("latest_mcap_sol"),
            "mcap_drawdown_ratio",
            "sniper_wallets_2s",
            F.round("sniper_volume_sol_2s", 4).alias("sniper_volume_sol_2s"),
            F.col("tokens_launched").cast("long").alias("dev_tokens_launched"),
            F.col("rugged_tokens_count").cast("long").alias("dev_rugged_count"),
            "flag_sniper_bundle",
            "flag_wash_trading",
            "flag_rug_pull",
            "flag_serial_dev",
            "risk_score",
            "risk_level",
            "risk_reasons",
            "computed_at",
        )
    )

    # Досчитываем средний Risk Score монет каждого дева для витрины dev_reputation
    dev_avg_risk_df = token_scores_df.groupBy("creator").agg(F.round(F.avg("risk_score"), 2).alias("avg_risk_score"))

    dev_reputation_df = (
        dev_agg_df.join(dev_avg_risk_df, on="creator", how="left")
        .fillna({"avg_risk_score": 0.0})
        .withColumn("computed_at", now_ts)
        .select(
            "creator",
            "tokens_launched",
            "migrated_count",
            "bundled_tokens_count",
            "wash_tokens_count",
            "rugged_tokens_count",
            "top_tokens_count",
            F.col("dev_total_volume_sol").alias("total_volume_sol"),
            "max_token_mcap_sol",
            "avg_risk_score",
            "dev_label",
            "computed_at",
        )
    )

    return token_scores_df, dev_reputation_df


def run_job(lookback_hours: int) -> None:
    ch_host = os.getenv("CLICKHOUSE_HOST", "localhost")
    ch_port = int(os.getenv("CLICKHOUSE_HTTP_PORT", "8123"))
    ch_db = os.getenv("CLICKHOUSE_DB", "pumpfun")
    ch_user = os.getenv("CLICKHOUSE_USER", "pump_user")
    ch_pass = os.getenv("CLICKHOUSE_PASSWORD", "pump_pass")

    ensure_antifraud_tables(ch_host, ch_port, ch_db, ch_user, ch_pass)

    jdbc_url = f"jdbc:ch://{ch_host}:{ch_port}/{ch_db}"
    jdbc_props = {
        "user": ch_user,
        "password": ch_pass,
        "driver": CLICKHOUSE_JDBC_DRIVER,
    }

    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    try:
        raw_subquery = f"""
        (
            SELECT
                ingested_at_ms,
                toString(event_kind) AS event_kind,
                toString(tx_type) AS tx_type,
                signature,
                mint,
                trader_public_key,
                token_amount,
                sol_amount,
                market_cap_sol,
                spot_price_sol,
                symbol,
                toInt32(is_mayhem_mode) AS is_mayhem_mode
            FROM {ch_db}.raw_pump_events
            WHERE event_time >= now('UTC') - INTERVAL {lookback_hours} HOUR
        ) AS raw_q
        """

        registry_subquery = f"""
        (
            SELECT
                mint,
                creator,
                symbol AS reg_symbol,
                toInt64(toUnixTimestamp64Milli(created_at)) AS created_at_ms,
                initial_mcap_sol,
                toInt32(is_mayhem_mode) AS reg_mayhem_mode
            FROM {ch_db}.tokens_registry FINAL
        ) AS reg_q
        """

        print(f"[SPARK] Выгружаем события из ClickHouse за последние {lookback_hours} ч...")
        raw_df = spark.read.jdbc(url=jdbc_url, table=raw_subquery, properties=jdbc_props)
        registry_df = spark.read.jdbc(url=jdbc_url, table=registry_subquery, properties=jdbc_props)

        events_count = raw_df.count()
        if events_count == 0:
            print("[SPARK] В raw_pump_events пока нет записей за выбранное окно.")
            return

        token_scores_df, dev_reputation_df = compute_antifraud_frames(raw_df, registry_df)
        token_scores_df.cache()
        dev_reputation_df.cache()

        tokens_cnt = token_scores_df.count()
        devs_cnt = dev_reputation_df.count()
        flagged_cnt = token_scores_df.filter(F.col("risk_score") > 0).count()

        print(f"[SPARK] Рассчитано токенов: {tokens_cnt} (с флагами риска: {flagged_cnt}) | Девов: {devs_cnt}")

        token_scores_df.write.mode("append").jdbc(
            url=jdbc_url, table=f"{ch_db}.token_risk_scores", properties=jdbc_props
        )
        dev_reputation_df.write.mode("append").jdbc(
            url=jdbc_url, table=f"{ch_db}.dev_reputation", properties=jdbc_props
        )
        print("[SPARK] Витрины token_risk_scores и dev_reputation успешно записаны в ClickHouse!\n")

        print("=== ТОП ПОДОЗРИТЕЛЬНЫХ МОНЕТ ===")
        token_scores_df.filter(F.col("risk_score") > 0).orderBy(
            F.col("risk_score").desc(), F.col("total_volume_sol").desc()
        ).select(
            "symbol", "mint", "risk_score", "risk_level", "risk_reasons", "total_volume_sol", "net_inflow_sol"
        ).show(10, truncate=False)

        print("=== ПРОФИЛИ ДЕВОВ И СЕРИЙНЫХ ФАБРИК ===")
        dev_reputation_df.orderBy(F.col("tokens_launched").desc(), F.col("avg_risk_score").desc()).select(
            "creator", "tokens_launched", "rugged_tokens_count", "bundled_tokens_count", "top_tokens_count", "dev_label"
        ).show(10, truncate=False)

    finally:
        spark.stop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="PySpark Antifraud Scoring Job for Pump.fun")
    parser.add_argument("--lookback-hours", type=int, default=24, help="Глубина анализа сырых событий в часах")
    args = parser.parse_args()
    run_job(lookback_hours=args.lookback_hours)