# Pump.fun Real-Time Analytics & Antifraud Pipeline

Дата-инженерный проект для мониторинга запусков и сделок в экосистеме **Pump.fun (Solana)** в реальном времени, а также поиска подозрительных токенов, снайпер-бандлов, wash-trading активности и серийных раг-девов.

## Стек
- **Ingestion & Buffer:** Python (`asyncio`, `websockets`, `aiokafka`), Redpanda, Redis
- **Hot OLAP Storage:** ClickHouse (`Kafka Engine`, `Materialized Views` для витрин 1s / 1m / 1h / 1d)
- **Batch Antifraud & Scoring:** PySpark + Apache Airflow
- **Serving & UI:** FastAPI + WebSocket/SSE + свечные графики

## Статус разработки
- [x] Этап 1: Разведка WebSocket-потока и детектор ранних аномалий
- [x] Этап 2: Горячий контур Redpanda + ClickHouse + Redis
- [ ] Этап 3: Антифрод-ядро и скоринг риска на PySpark
- [ ] Этап 4: Оркестрация пайплайнов в Airflow
- [ ] Этап 5: Бэкенд API и веб-дашборд со сканером монет