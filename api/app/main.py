from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

from app.routers import devs, health, metrics, tokens

app = FastAPI(
    title="Pump.fun Analytics API",
    description="REST API для аналитики сделок, витрин токенов и скоринга девов на Pump.fun",
    version="0.2.0",
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Системные эндпоинты (/health)
app.include_router(health.router, tags=["System"])

# Потоковые метрики и общая сводка (/metrics/stream, /metrics/summary)
app.include_router(metrics.router, prefix="/metrics", tags=["Metrics"])

# Витрины токенов, скоринг рисков и свечи (/tokens/top, /tokens/risks, /tokens/{mint}/candles)
app.include_router(tokens.router, prefix="/tokens", tags=["Tokens"])

# Репутация создателей и кластеры финансирования Helius (/devs/suspicious, /devs/clusters)
app.include_router(devs.router, prefix="/devs", tags=["Devs & Helius"])


@app.get("/", tags=["System"], summary="Корневой эндпоинт")
def root() -> dict:
    return {
        "service": "pumpfun-analytics-api",
        "version": "0.2.0",
        "docs_url": "/docs",
        "health_url": "/health",
    }