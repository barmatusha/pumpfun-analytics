# Pump.fun Real-Time Analytics & Antifraud Pipeline

Дата-инженерный пет-проект для мониторинга запусков и сделок в экосистеме **Pump.fun (Solana)** в реальном времени, а также выявления подозрительных токенов, снайпер-бандлов, wash-trading активности и серийных «фабрик» разработчиков (девов).

## Архитектура и стек
- **Ingestion & Buffer:** Python (`asyncio`, `websockets`, `aiokafka`, `python-dotenv`), **Redpanda** (топик `pump_events`), **Redis** (секундный пульс и `Pub/Sub` для live-ленты).
- **Hot OLAP Storage:** **ClickHouse** (`Kafka Engine`, карантин ошибок `kafka_dlq_errors`, слой Bronze `raw_pump_events`, реестр `tokens_registry`, `Materialized Views` для витрин `metrics_1s`, `candles_1m`, `token_stats_1h`, `token_stats_1d`).
- **Batch Antifraud & Scoring:** **PySpark** (`antifraud_scoring.py` + ClickHouse JDBC) и **Apache Airflow** (в планах оркестрации).
- **Serving & UI:** **FastAPI** + WebSocket/SSE + свечные графики (в планах).
- **Tests:** **pytest** (unit-тесты формул антифрода и защиты от ложных срабатываний).

## Структура репозитория
```text
pumpfun-analytics/
├── collector/
│   ├── recon_collector.py          # Этап 1: разведка потока, схемы и аномалий
│   └── stream_collector.py         # Этап 2: боевой коллектор -> Redpanda & Redis
├── clickhouse/
│   └── init/
│       ├── 01_schema.sql           # Шлюз Kafka, DLQ, Bronze, витрины 1s/1m/1h/1d
│       └── 02_antifraud_schema.sql  # Витрины token_risk_scores и dev_reputation
├── spark_jobs/
│   └── antifraud_scoring.py        # Этап 3: детекторы рисков и репутации девов
├── tests/
│   └── test_antifraud_scoring.py   # Unit-тесты логики скоринга
├── docker-compose.yml
├── requirements-dev.txt
└── .env.example
```

## Метрики и логика вычисления рисков

### Флаги и баллы риска монеты (`token_risk_scores`)
Итоговый `risk_score` рассчитывается в PySpark по шкале **0–100** (с ограничением `LEAST(100, ...)`):

| Метрика / Флаг | Как вычисляется | Вес | Что сигнализирует |
|---|---|---:|---|
| `flag_sniper_bundle` | Покупки не-создателя в окне `[-500 мс, +2500 мс]` от создания монеты: `sniper_wallets_2s >= 3` или (`>= 2` и `sniper_volume_sol_2s >= 1.5`) | +30 | Снайпер-бандл / синхронный выкуп на старте |
| `flag_serial_dev` | Разметка создателя в `dev_reputation`: `serial_rugger` или `suspicious_factory` | +25 | Монета от «фабрики» или серийного дева |
| `flag_rug_pull` | При `total_volume_sol >= 2.0`: просадка от пика `mcap_drawdown_ratio >= 0.65` или (при `is_mayhem_mode = 0`) чистый отток `net_inflow_sol <= -1.5` | +25 | Резкий дамп капитализации / слив ликвидности |
| `flag_wash_trading` | При `is_mayhem_mode = 0`, `total_trades >= 10`, `trades_per_wallet >= 4.0` и `abs(net_inflow_sol) / total_volume_sol <= 0.20` | +20 | Круговая накрутка объема ботами |

**Уровни риска (`risk_level`):**
- `high` — `risk_score >= 60`
- `medium` — `25 <= risk_score < 60`
- `low` — `risk_score < 25`

**Учёт режима Mayhem (`is_mayhem_mode`):** встроенный агент платформы может генерировать частые сделки и менять `trades_per_wallet`, поэтому `flag_wash_trading` и оттоковая ветка `flag_rug_pull` явно исключают `is_mayhem_mode = 1`, чтобы не штрафовать легальный режим за wash trading.

### Классификация разработчиков и «фабрик» (`dev_reputation`)
Создатели группируются по `creator` с учётом запусков, миграций, бандлов, рагов и объёмов:
- `serial_rugger` — `rugged_tokens_count >= 2` либо (`tokens_launched >= 2`, `rugged_tokens_count >= 1` и `bundled_tokens_count >= 1`).
- `suspicious_factory` — `tokens_launched >= 3` либо (`tokens_launched >= 2` и есть хотя бы один раг или бандл).
- `top_performer` — `migrated_count >= 1` либо (`top_tokens_count >= 1` и `rugged_tokens_count == 0`).
- `neutral` — остальные профили без выраженных аномалий.

## Тестирование
Unit-тесты лежат в `tests/test_antifraud_scoring.py` и проверяют чистую трансформацию `compute_antifraud_frames` на синтетических DataFrame (без необходимости поднимать Docker или ходить в сеть):
- детектирование снайпер-бандла и дампа (`flag_sniper_bundle == 1`, `flag_rug_pull == 1`, рост `risk_score`);
- исключение `is_mayhem_mode == 1` из `flag_wash_trading` (`risk_score == 0`).

Запуск тестов:
```powershell
python -m pytest tests/test_antifraud_scoring.py
```

## Как запускали модули проекта

### 1. Окружение и секреты
```powershell
# В PyCharm используется локальное .venv
pip install -r requirements-dev.txt

# Создать .env из шаблона и заполнить ключи (файл .env в Git не попадает)
Copy-Item .env.example .env
```

### 2. Этап 1 — разведка WebSocket-потока
```powershell
python collector/recon_collector.py --provider pumpdev --duration 120 --max-tokens 5
```

### 3. Этап 2 — горячий контур и стриминг
```powershell
docker compose up -d
docker compose ps

# Опционально: диагностика авторизации ключа
python collector/stream_collector.py --check-auth

# Запуск боевого коллектора
python collector/stream_collector.py
```
Веб-консоль ClickHouse: `http://localhost:8123/play` (`pump_user` / `pump_pass`). В `/play` запросы выполняются по одному (multi-statement отключён).

### 4. Этап 3 — локальный PySpark-скоринг
В Windows для локального запуска PySpark требуются `JAVA_HOME` (JDK 17/21) и `HADOOP_HOME` (с `bin\winutils.exe`). При первом запуске Spark подтягивает JDBC-драйвер ClickHouse через Ivy.
```powershell
python -m pytest tests/test_antifraud_scoring.py
python spark_jobs/antifraud_scoring.py --lookback-hours 24
```

## Этап 4: Оркестрация в Airflow (DQ-проверки, Helius RPC и сводки)

Оркестрация вынесена в отдельный Docker Compose-стек (`airflow/docker-compose.airflow.yml`) с кастомным образом (`airflow/Dockerfile`), в котором предустановлены `clickhouse-connect` и `python-dotenv`. Контейнеры Airflow подключаются к сети ClickHouse (`pumpfun-analytics_default`), используют `CLICKHOUSE_HOST=pump-clickhouse` и читают ключи Helius из корневого `.env` через `${HELIUS_API_KEY:-}` и `${HELIUS_RPC_URL:-}`.

### Состав и DAG'и
* `airflow/dags/pumpfun_quality_and_scoring_dag.py` (`pumpfun_quality_and_enrichment`):
  * `check_clickhouse_dq` — проверка качества данных и свежести таблиц ClickHouse (`check_clickhouse_dq.py --allow-stale-raw`).
  * `enrich_suspicious_devs_helius` — обогащение профилей разработчиков через Helius RPC (если заданы `HELIUS_API_KEY` / `HELIUS_RPC_URL`).
* `airflow/dags/pumpfun_daily_dev_clusters_dag.py` (`pumpfun_daily_dev_clusters_summary`):
  * `log_dev_reputation_and_funding_counts` — логирование актуальных счётчиков по `dev_reputation` и `dev_funding_profiles`.

### Конфигурация окружения (`.env`)
Секреты хранятся в корневом `.env` (файл в `.gitignore`, не коммитится) и подставляются при запуске Compose:
* `HELIUS_API_KEY`
* `HELIUS_RPC_URL`
* Параметры подключения ClickHouse (для контейнеров Airflow в Compose жёстко задаётся `CLICKHOUSE_HOST=pump-clickhouse`, чтобы не перехватывался `localhost`).

### Запуск и подключение к сети ClickHouse

```powershell
# 1. Проверить имя сети контейнера ClickHouse
docker inspect --format='{{range $k,$v := .NetworkSettings.Networks}}{{$k}} {{end}}' pump-clickhouse

# 2. Поднять стек Airflow с корневым .env
docker compose --env-file .env -f airflow/docker-compose.airflow.yml up -d --force-recreate

# 3. Если сеть не закреплена как external в Compose, подключить контейнеры Airflow к сети ClickHouse
docker network connect pumpfun-analytics_default pump-airflow-scheduler
docker network connect pumpfun-analytics_default pump-airflow-web
```

### Проверки

```powershell
# Проверка DNS и доступа к ClickHouse из контейнера Airflow
docker exec pump-airflow-scheduler getent hosts pump-clickhouse

# Проверка проброса переменных Helius и хоста ClickHouse
docker exec pump-airflow-scheduler printenv HELIUS_API_KEY
docker exec pump-airflow-scheduler printenv CLICKHOUSE_HOST
```

* В Airflow UI (`http://localhost:8080`) вручную прогнать оба DAG'а:
  * `pumpfun_quality_and_enrichment` — обе задачи (`check_clickhouse_dq`, `enrich_suspicious_devs_helius`) в статусе `success`.
  * `pumpfun_daily_dev_clusters_summary` — `log_dev_reputation_and_funding_counts` в статусе `success` с выводом счётчиков по `dev_reputation` и `dev_funding_profiles`.

## Этап 5: FastAPI Backend и Streamlit + Plotly Dashboard

На этом этапе добавлены REST API поверх витрин ClickHouse/Redis и веб-дашборд для мониторинга потока, антифрод-скоринга токенов и кластеров финансирования создателей (Helius RPC).

### Структура

* `api/` — FastAPI (`config.py`, `db.py`, `main.py`, роутеры `health`, `metrics`, `tokens`, `devs`), `requirements.txt`.
* `frontend/` — клиент `api_client.py` и дашборд `dashboard.py` (Streamlit + Plotly), `requirements.txt`.

### Эндпоинты API

* `GET /health` — проверка доступности ClickHouse и Redis.
* `GET /metrics/summary` — общие KPI по базе.
* `GET /metrics/stream` — секундный поток из `metrics_1s` (`AggregatingMergeTree`, `GROUP BY` + `uniqMerge`).
* `GET /tokens/top`, `GET /tokens/risks`, `GET /tokens/{mint}/candles` — лидеры, антифрод-скоринг и минутные свечи OHLCV (`candles_1m`, формат цен `.9f` в SOL).
* `GET /devs/suspicious`, `GET /devs/clusters` — репутация создателей (`FINAL`, алиас `AS d` до `FINAL`) и кластеры доноров Helius.

### Локальный запуск (из корня репозитория, активен `.venv`)

1. Зависимости (один раз):

```powershell
python -m pip install -r api/requirements.txt -r frontend/requirements.txt
```

2. FastAPI (`http://127.0.0.1:8000/docs`):

```powershell
python -m uvicorn app.main:app --app-dir api --reload --host 127.0.0.1 --port 8000
```

3. Streamlit (`http://localhost:8501`):

```powershell
python -m streamlit run frontend/dashboard.py
```

4. Опционально — живой поток на минуту:

```powershell
python collector\stream_collector.py
```

### Запуск API и дашборда через Docker Compose

Сервисы `api` (`pump-api`) и `frontend` (`pump-dashboard`) упакованы в собственные образы (`api/Dockerfile`, `frontend/Dockerfile`) и подключаются к общей сети Compose рядом с `clickhouse`, `redis` и `redpanda`.

#### Сборка и старт

```powershell
docker compose config --quiet
docker compose up -d --build clickhouse api frontend
docker compose ps
```

#### Проверка доступности

- Swagger / OpenAPI: `http://127.0.0.1:8000/docs`
- Проверка здоровья API:

```powershell
Invoke-RestMethod -Uri "[http://127.0.0.1:8000/health](http://127.0.0.1:8000/health)" | ConvertTo-Json -Depth 4
```

- Дашборд Streamlit: `http://localhost:8501`

#### Ключевые нюансы конфигурации

- **Внутренняя сеть Compose:** `frontend` обращается к бэкенду по имени сервиса (`API_BASE_URL=http://api:8000`), а `api` — к базам по `clickhouse` и `redis`.
- **Healthcheck ClickHouse:** проверка настроена по `127.0.0.1:8123/ping`, чтобы избежать отказа подключения при обращении к IPv6 `localhost` (`[::1]`).
- **Порты на хосте:** перед запуском контейнеров останови локальные `uvicorn` (`8000`) и `streamlit` (`8501`), если они запущены из `.venv`.

## Статус разработки
- [x] Этап 1: Разведка WebSocket-потока и детектор ранних аномалий
- [x] Этап 2: Горячий контур Redpanda + ClickHouse + Redis
- [x] Этап 3: Антифрод-ядро и скоринг риска на PySpark
- [x] Этап 4: Оркестрация пайплайнов в Airflow и обогащение через RPC
- [x] Этап 5: Бэкенд API и веб-дашборд со сканером монет