import os
from typing import Any, Optional
import requests

# Адрес FastAPI-бэкенда: локально 127.0.0.1:8000, в Docker переопределяется через env
API_BASE_URL = os.getenv("API_BASE_URL", "http://127.0.0.1:8000").rstrip("/")

# Тайм-аут в секундах, чтобы интерфейс не зависал при сетевых сбоях
REQUEST_TIMEOUT = 10


def _get(path: str, params: Optional[dict[str, Any]] = None) -> dict[str, Any]:
    """
    Базовая обертка для GET-запросов к FastAPI.
    Автоматически отбрасывает параметры со значением None и проверяет HTTP-статус.
    """
    url = f"{API_BASE_URL}{path}"
    clean_params = {k: v for k, v in (params or {}).items() if v is not None}

    response = requests.get(url, params=clean_params, timeout=REQUEST_TIMEOUT)
    response.raise_for_status()
    return response.json()


def fetch_health() -> dict[str, Any]:
    """
    Проверяет доступность самого API, ClickHouse и Redis.
    При выключенном бэкенде возвращает статус 'offline' вместо падения с исключением.
    """
    try:
        return _get("/health")
    except requests.RequestException as exc:
        return {
            "status": "offline",
            "error": str(exc),
            "services": {},
        }


def fetch_summary() -> dict[str, Any]:
    """Загружает общие KPI-счетчики по всей базе (/metrics/summary)."""
    return _get("/metrics/summary")


def fetch_metrics_stream(limit: int = 120) -> list[dict[str, Any]]:
    """Загружает последние секундные бакеты активности (/metrics/stream)."""
    data = _get("/metrics/stream", params={"limit": limit})
    return data.get("items", [])


def fetch_top_tokens(hours: int = 24, limit: int = 25) -> list[dict[str, Any]]:
    """Загружает лидеров по объему торгов за окно `hours` (/tokens/top)."""
    data = _get("/tokens/top", params={"hours": hours, "limit": limit})
    return data.get("items", [])


def fetch_token_candles(mint: str, limit: int = 120) -> list[dict[str, Any]]:
    """Загружает минутные японские свечи OHLCV для выбранного токена."""
    data = _get(f"/tokens/{mint}/candles", params={"limit": limit})
    return data.get("items", [])


def fetch_token_risks(
    min_score: int = 0,
    risk_level: Optional[str] = None,
    limit: int = 50,
) -> list[dict[str, Any]]:
    """Загружает витрину антифрод-скоринга токенов (/tokens/risks)."""
    data = _get(
        "/tokens/risks",
        params={"min_score": min_score, "risk_level": risk_level, "limit": limit},
    )
    return data.get("items", [])


def fetch_suspicious_devs(
    min_risk_score: float = 0.0,
    dev_label: Optional[str] = None,
    only_enriched: bool = False,
    limit: int = 50,
) -> list[dict[str, Any]]:
    """Загружает репутацию создателей токенов вместе с данными Helius RPC."""
    data = _get(
        "/devs/suspicious",
        params={
            "min_risk_score": min_risk_score,
            "dev_label": dev_label,
            "only_enriched": str(only_enriched).lower(),
            "limit": limit,
        },
    )
    return data.get("items", [])


def fetch_dev_clusters(min_devs: int = 1, limit: int = 30) -> list[dict[str, Any]]:
    """Загружает кластеры кошельков-доноров из dev_funding_profiles (/devs/clusters)."""
    data = _get("/devs/clusters", params={"min_devs": min_devs, "limit": limit})
    return data.get("items", [])