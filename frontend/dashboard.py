import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
from plotly.subplots import make_subplots
import streamlit as st

import api_client

# 1. Базовая настройка страницы (должна быть самым первым вызовом Streamlit)
st.set_page_config(
    page_title="Pump.fun Analytics & Anti-Fraud",
    page_icon="📊",
    layout="wide",
)


# --- Кэширующие обертки (TTL = 10 сек), чтобы переключение вкладок не нагружало БД ---
@st.cache_data(ttl=10, show_spinner=False)
def load_summary() -> dict:
    return api_client.fetch_summary()


@st.cache_data(ttl=5, show_spinner=False)
def load_stream(limit: int) -> list[dict]:
    return api_client.fetch_metrics_stream(limit=limit)


@st.cache_data(ttl=10, show_spinner=False)
def load_top_tokens(hours: int, limit: int) -> list[dict]:
    return api_client.fetch_top_tokens(hours=hours, limit=limit)


@st.cache_data(ttl=10, show_spinner=False)
def load_candles(mint: str, limit: int) -> list[dict]:
    return api_client.fetch_token_candles(mint=mint, limit=limit)


@st.cache_data(ttl=10, show_spinner=False)
def load_token_risks(min_score: int, risk_level: str | None, limit: int) -> list[dict]:
    return api_client.fetch_token_risks(
        min_score=min_score, risk_level=risk_level, limit=limit
    )


@st.cache_data(ttl=10, show_spinner=False)
def load_suspicious_devs(
    min_risk_score: float, only_enriched: bool, limit: int
) -> list[dict]:
    return api_client.fetch_suspicious_devs(
        min_risk_score=min_risk_score, only_enriched=only_enriched, limit=limit
    )


@st.cache_data(ttl=15, show_spinner=False)
def load_clusters(min_devs: int, limit: int) -> list[dict]:
    return api_client.fetch_dev_clusters(min_devs=min_devs, limit=limit)


def short_addr(addr: str | None) -> str:
    """Сокращает длинный Solana-адрес для подписей на графиках (AbCd12...9xYz)."""
    if not addr or len(addr) <= 12:
        return addr or "—"
    return f"{addr[:6]}...{addr[-4:]}"


# --- Боковая панель: статус контура и управление обновлением ---
with st.sidebar:
    st.header("⚙️ Контур системы")
    st.caption(f"API: `{api_client.API_BASE_URL}`")

    health = api_client.fetch_health()
    status = health.get("status", "offline")

    if status == "ok":
        st.success("API • ClickHouse • Redis: OK")
    elif status == "degraded":
        st.warning("API доступен, но часть БД недоступна")
        st.json(health.get("services", {}))
    else:
        st.error("FastAPI недоступен")
        st.caption(health.get("error", ""))

    if st.button("🔄 Обновить данные", use_container_width=True):
        st.cache_data.clear()
        st.rerun()

    st.divider()
    st.subheader("Параметры витрин")
    hours_window = st.slider("Окно топа токенов (часы)", min_value=1, max_value=168, value=24)
    top_limit = st.slider("Токенов в таблице лидеров", min_value=5, max_value=100, value=25)
    stream_limit = st.slider("Окно live-потока (сек)", min_value=30, max_value=300, value=120)

# Если FastAPI выключен — останавливаем отрисовку с понятной подсказкой
if status == "offline":
    st.title("📊 Pump.fun Real-Time Analytics & Anti-Fraud")
    st.error(
        "Не удалось подключиться к FastAPI на `127.0.0.1:8000`. "
        "Убедись, что сервер запущен командой: "
        "`python -m uvicorn app.main:app --app-dir api --reload --host 127.0.0.1 --port 8000`"
    )
    st.stop()


# --- Шапка и блок карточек KPI ---
st.title("📊 Pump.fun Real-Time Analytics & Anti-Fraud")

summary = load_summary()
st.caption(f"Последнее событие в базе (UTC): **{summary.get('last_event_time', '—')}**")

kpi1, kpi2, kpi3, kpi4, kpi5 = st.columns(5)
kpi1.metric("Сырых событий", f"{summary.get('total_events', 0):,}")
kpi2.metric("Токенов в реестре", f"{summary.get('registered_tokens', 0):,}")
kpi3.metric(
    "High-Risk токены",
    f"{summary.get('high_risk_tokens', 0):,}",
    help=f"Из {summary.get('scored_tokens', 0):,} проскоренных токенов (risk_score >= 60)",
)
kpi4.metric(
    "Подозрительные девы",
    f"{summary.get('flagged_devs', 0):,}",
    help=f"Всего создателей в витрине: {summary.get('total_devs', 0):,}",
)
kpi5.metric(
    "Обогащено Helius RPC",
    f"{summary.get('helius_enriched_devs', 0):,}",
    help="Девы с найденным ончейн-профилем финансирования в SOL",
)

st.divider()

# --- Основная рабочая область на 3 вкладках ---
tab_market, tab_risks, tab_devs = st.tabs(
    [
        "📈 Пульс и Топ токенов",
        "🛡️ Антифрод-скоринг токенов",
        "🕵️ Репутация девов и Helius-кластеры",
    ]
)

# ==============================================================================
# ВКЛАДКА 1: Секундный поток, таблица лидеров и свечной график OHLCV
# ==============================================================================
with tab_market:
    st.subheader("Секундный пульс площадки (`metrics_1s`)")
    stream_items = load_stream(limit=stream_limit)

    if not stream_items:
        st.info(
            "Секундная витрина `metrics_1s` сейчас пуста (вероятно, `stream_collector.py` остановлен "
            "или записи вышли за окно хранения). Запусти коллектор, чтобы увидеть live-пульс сделок."
        )
    else:
        df_stream = pd.DataFrame(stream_items)
        df_stream["sec_bucket"] = pd.to_datetime(df_stream["sec_bucket"])

        col_vol, col_trades = st.columns(2)
        with col_vol:
            fig_vol = px.bar(
                df_stream,
                x="sec_bucket",
                y="volume_sol",
                title="Посекундный объем торгов (SOL)",
                labels={"sec_bucket": "Время (UTC)", "volume_sol": "Объем (SOL)"},
            )
            fig_vol.update_layout(height=320, margin=dict(l=10, r=10, t=40, b=10))
            st.plotly_chart(fig_vol, use_container_width=True)

        with col_trades:
            fig_trades = px.line(
                df_stream,
                x="sec_bucket",
                y=["buys", "sells", "creates"],
                title="Покупки, продажи и создание новых токенов",
                labels={"sec_bucket": "Время (UTC)", "value": "Кол-во транзакций", "variable": "Тип"},
            )
            fig_trades.update_layout(height=320, margin=dict(l=10, r=10, t=40, b=10))
            st.plotly_chart(fig_trades, use_container_width=True)

    st.subheader(f"Лидеры по объему торгов за {hours_window} ч (`token_stats_1h`)")
    top_tokens = load_top_tokens(hours=hours_window, limit=top_limit)

    if not top_tokens:
        st.warning("В витрине `token_stats_1h` пока нет агрегированных данных.")
    else:
        df_top = pd.DataFrame(top_tokens)
        # Если токен был создан до старта коллектора, его имя/символ в реестре могут быть пустыми
        df_top["symbol"] = df_top["symbol"].replace("", "—").fillna("—")
        df_top["name"] = df_top["name"].replace("", "Unknown").fillna("Unknown")

        st.dataframe(
            df_top[
                [
                    "symbol",
                    "name",
                    "mint",
                    "volume_sol",
                    "trades",
                    "buys",
                    "sells",
                    "unique_traders",
                    "max_mcap_sol",
                    "last_mcap_sol",
                    "risk_score",
                    "risk_level",
                ]
            ],
            use_container_width=True,
            hide_index=True,
        )

        # Выбор токена из топа для отрисовки минутных японских свечей
        st.subheader("Минутные японские свечи OHLCV (`candles_1m`)")
        token_options = {
            f"{row['symbol']} ({short_addr(row['mint'])}) — Vol: {row['volume_sol']} SOL": row["mint"]
            for _, row in df_top.iterrows()
        }
        col_sel, col_lim = st.columns([3, 1])
        with col_sel:
            selected_label = st.selectbox("Выбери токен для разбора графика:", list(token_options.keys()))
        with col_lim:
            candles_limit = st.number_input("Свечей (мин)", min_value=10, max_value=720, value=120, step=30)

        selected_mint = token_options[selected_label]
        candles = load_candles(mint=selected_mint, limit=int(candles_limit))

        if not candles:
            st.info(f"Для токена `{selected_mint}` нет записей в `candles_1m` (возможно, не было сделок со спотовой ценой).")
        else:
            df_candles = pd.DataFrame(candles)
            df_candles["min_bucket"] = pd.to_datetime(df_candles["min_bucket"])

            # Строим двухэтажный график: сверху свечи OHLC, снизу столбики объема в SOL
            fig_ohlc = make_subplots(
                rows=2,
                cols=1,
                shared_xaxes=True,
                vertical_spacing=0.07,
                row_heights=[0.7, 0.3],
                subplot_titles=(f"Цена токена {selected_mint} (SOL)", "Объем торгов (SOL)"),
            )

            fig_ohlc.add_trace(
                go.Candlestick(
                    x=df_candles["min_bucket"],
                    open=df_candles["open"],
                    high=df_candles["high"],
                    low=df_candles["low"],
                    close=df_candles["close"],
                    name="OHLC",
                ),
                row=1,
                col=1,
            )

            fig_ohlc.add_trace(
                go.Bar(
                    x=df_candles["min_bucket"],
                    y=df_candles["volume_sol"],
                    name="Volume (SOL)",
                ),
                row=2,
                col=1,
            )

            # Формат .9f показывает цену в SOL с точностью до 1 лампорта (1e-9 SOL)
            fig_ohlc.update_yaxes(tickformat=".9f", row=1, col=1)
            fig_ohlc.update_layout(
                xaxis_rangeslider_visible=False,
                height=520,
                showlegend=False,
                margin=dict(l=15, r=15, t=45, b=15),
            )
            st.plotly_chart(fig_ohlc, use_container_width=True)


# ==============================================================================
# ВКЛАДКА 2: Антифрод-скоринг токенов (снайперы, вош-трейдинг, просадка капы)
# ==============================================================================
with tab_risks:
    st.subheader("Витрина антифрод-скоринга (`token_risk_scores`)")

    f_col1, f_col2, f_col3 = st.columns(3)
    with f_col1:
        min_risk = st.slider("Минимальный Risk Score", min_value=0, max_value=100, value=0, step=5)
    with f_col2:
        level_choice = st.selectbox("Уровень риска", ["Все", "CRITICAL", "HIGH", "MEDIUM", "LOW"])
    with f_col3:
        risks_limit = st.number_input("Лимит строк", min_value=10, max_value=200, value=50, step=10)

    api_level = None if level_choice == "Все" else level_choice
    risk_items = load_token_risks(min_score=min_risk, risk_level=api_level, limit=int(risks_limit))

    if not risk_items:
        st.info("По выбранным фильтрам токенов не найдено.")
    else:
        df_risks = pd.DataFrame(risk_items)
        df_risks["symbol"] = df_risks["symbol"].replace("", "—").fillna("—")
        # Ограничиваем минимальный размер точки единицей, чтобы токены с малым числом сделок были видны
        df_risks["bubble_size"] = df_risks["total_trades"].clip(lower=1)

        fig_scatter = px.scatter(
            df_risks,
            x="total_volume_sol",
            y="risk_score",
            size="bubble_size",
            color="risk_level",
            hover_name="symbol",
            hover_data=["mint", "total_trades", "sniper_wallets_2s", "mcap_drawdown_ratio", "risk_reasons"],
            title="Карта рисков: Объем торгов (SOL) vs Risk Score",
            labels={
                "total_volume_sol": "Суммарный объем (SOL)",
                "risk_score": "Risk Score (0–100)",
                "risk_level": "Уровень риска",
            },
        )
        fig_scatter.update_layout(height=380, margin=dict(l=10, r=10, t=40, b=10))
        st.plotly_chart(fig_scatter, use_container_width=True)

        st.dataframe(
            df_risks[
                [
                    "symbol",
                    "mint",
                    "risk_score",
                    "risk_level",
                    "risk_reasons",
                    "total_volume_sol",
                    "total_trades",
                    "unique_traders",
                    "sniper_wallets_2s",
                    "mcap_drawdown_ratio",
                    "flag_sniper_bundle",
                    "flag_wash_trading",
                    "flag_rug_pull",
                    "flag_serial_dev",
                    "creator",
                ]
            ],
            use_container_width=True,
            hide_index=True,
        )


# ==============================================================================
# ВКЛАДКА 3: Репутация создателей и кластеры финансирования Helius RPC
# ==============================================================================
with tab_devs:
    st.subheader("Репутация создателей токенов + профили Helius (`dev_reputation` ⟕ `dev_funding_profiles`)")

    d_col1, d_col2, d_col3 = st.columns([2, 2, 1])
    with d_col1:
        dev_min_score = st.slider("Мин. средний риск-скор дева", min_value=0.0, max_value=100.0, value=0.0, step=5.0)
    with d_col2:
        only_helius = st.checkbox("Показывать только обогащенных через Helius RPC", value=False)
    with d_col3:
        devs_limit = st.number_input("Лимит девов", min_value=10, max_value=200, value=50, step=10)

    devs_items = load_suspicious_devs(
        min_risk_score=dev_min_score,
        only_enriched=only_helius,
        limit=int(devs_limit),
    )

    if not devs_items:
        st.info("Нет записей по заданным условиям фильтрации.")
    else:
        df_devs = pd.DataFrame(devs_items)
        st.dataframe(
            df_devs[
                [
                    "creator",
                    "dev_label",
                    "avg_risk_score",
                    "tokens_launched",
                    "rugged_tokens_count",
                    "bundled_tokens_count",
                    "wash_tokens_count",
                    "total_volume_sol",
                    "funding_source",
                    "funding_sol",
                    "rpc_status",
                    "first_seen_at",
                ]
            ],
            use_container_width=True,
            hide_index=True,
        )

    st.divider()
    st.subheader("Кластеры кошельков-доноров (`dev_funding_profiles`)")

    c_col1, c_col2 = st.columns([2, 1])
    with c_col1:
        min_cluster_devs = st.slider(
            "Минимум профинансированных девов на один кошелек-источник",
            min_value=1,
            max_value=20,
            value=1,
        )
    with c_col2:
        clusters_limit = st.number_input("Лимит кластеров", min_value=5, max_value=100, value=25, step=5)

    cluster_items = load_clusters(min_devs=min_cluster_devs, limit=int(clusters_limit))

    if not cluster_items:
        st.info("Кластеры финансирования с таким порогом пока не обнаружены.")
    else:
        df_clusters = pd.DataFrame(cluster_items)
        df_clusters["donor_short"] = df_clusters["funding_source"].apply(short_addr)

        fig_clusters = px.bar(
            df_clusters,
            x="donor_short",
            y="funded_devs_count",
            color="cluster_avg_risk_score",
            hover_data=["funding_source", "total_funded_sol", "last_enriched_at"],
            title="Кошельки-доноры по числу профинансированных девов и среднему риску",
            labels={
                "donor_short": "Кошелек-донор",
                "funded_devs_count": "Профинансировано девов",
                "cluster_avg_risk_score": "Средний Risk Score",
            },
            color_continuous_scale="YlOrRd",
        )
        fig_clusters.update_layout(height=360, margin=dict(l=10, r=10, t=40, b=10))
        st.plotly_chart(fig_clusters, use_container_width=True)

        st.dataframe(
            df_clusters[
                [
                    "funding_source",
                    "funded_devs_count",
                    "total_funded_sol",
                    "cluster_avg_risk_score",
                    "sample_creators",
                    "last_enriched_at",
                ]
            ],
            use_container_width=True,
            hide_index=True,
        )