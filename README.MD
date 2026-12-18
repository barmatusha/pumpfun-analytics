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

## Статус разработки
- [x] Этап 1: Разведка WebSocket-потока и детектор ранних аномалий
- [x] Этап 2: Горячий контур Redpanda + ClickHouse + Redis
- [x] Этап 3: Антифрод-ядро и скоринг риска на PySpark
- [ ] Этап 4: Оркестрация пайплайнов в Airflow и обогащение через RPC
- [ ] Этап 5: Бэкенд API и веб-дашборд со сканером монет