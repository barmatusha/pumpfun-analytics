import pytest
from pyspark.sql import SparkSession

from spark_jobs.antifraud_scoring import compute_antifraud_frames


@pytest.fixture(scope="session")
def spark():
    session = (
        SparkSession.builder.appName("AntifraudUnitTests")
        .master("local[1]")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield session
    session.stop()


def test_bundle_detected_and_mayhem_exempt_from_wash(spark):
    registry_rows = [
        ("mint_scam", "dev_bad", "SCAM", 1_000_000, 30.0, 0),
        ("mint_mayhem", "dev_good", "MAYM", 1_000_000, 30.0, 1),
    ]
    registry_df = spark.createDataFrame(
        registry_rows,
        ["mint", "creator", "reg_symbol", "created_at_ms", "initial_mcap_sol", "reg_mayhem_mode"],
    )

    raw_rows = [
        # 3 снайпера выкупают mint_scam за первые 1.2 секунды + последующий слив дева
        (1_000_400, "trade", "buy", "s1", "mint_scam", "sniper_1", 100.0, 1.0, 35.0, 0.01, "SCAM", 0),
        (1_000_800, "trade", "buy", "s2", "mint_scam", "sniper_2", 100.0, 1.0, 40.0, 0.01, "SCAM", 0),
        (1_001_200, "trade", "buy", "s3", "mint_scam", "sniper_3", 100.0, 1.0, 45.0, 0.01, "SCAM", 0),
        (1_050_000, "trade", "sell", "s4", "mint_scam", "dev_bad", 500.0, 5.5, 12.0, 0.003, "SCAM", 0),
    ]
    # 12 круговых сделок одного агента на mint_mayhem (is_mayhem_mode = 1)
    for i in range(12):
        side = "buy" if i % 2 == 0 else "sell"
        raw_rows.append(
            (1_010_000 + i * 1000, "trade", side, f"m{i}", "mint_mayhem", "mayhem_bot", 50.0, 0.5, 32.0, 0.01, "MAYM", 1)
        )

    raw_df = spark.createDataFrame(
        raw_rows,
        [
            "ingested_at_ms", "event_kind", "tx_type", "signature", "mint",
            "trader_public_key", "token_amount", "sol_amount", "market_cap_sol",
            "spot_price_sol", "symbol", "is_mayhem_mode",
        ],
    )

    scores_df, _ = compute_antifraud_frames(raw_df, registry_df)
    by_mint = {row["mint"]: row for row in scores_df.collect()}

    assert by_mint["mint_scam"]["flag_sniper_bundle"] == 1
    assert by_mint["mint_scam"]["flag_rug_pull"] == 1
    assert by_mint["mint_scam"]["risk_score"] >= 55

    # Легальный Mayhem-режим не должен помечаться как wash trading
    assert by_mint["mint_mayhem"]["flag_wash_trading"] == 0
    assert by_mint["mint_mayhem"]["risk_score"] == 0