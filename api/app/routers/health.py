from fastapi import APIRouter
from app.db import get_ch_client, get_redis_client

# Создаем модульный роутер — потом подключим его к главному приложению в main.py
router = APIRouter()


@router.get("/health", summary="Проверка состояния API и подключений к БД")
def health_check() -> dict:
    """
    Пингует ClickHouse и Redis.
    Используется для мониторинга, Docker healthcheck и быстрой диагностики контура.
    """
    ch_ok = False
    ch_error = None

    redis_ok = False
    redis_error = None

    # 1. Проверяем доступность ClickHouse простым запросом SELECT 1
    ch_client = None
    try:
        ch_client = get_ch_client()
        result = ch_client.query("SELECT 1").result_rows
        ch_ok = bool(result and result[0][0] == 1)
    except Exception as exc:
        ch_error = str(exc)
    finally:
        # Всегда закрываем сессию, даже если запрос упал с ошибкой
        if ch_client is not None:
            ch_client.close()

    # 2. Проверяем доступность Redis командой PING
    try:
        r_client = get_redis_client()
        redis_ok = bool(r_client.ping())
    except Exception as exc:
        redis_error = str(exc)

    # Итоговый статус "ok", только если живы оба хранилища, иначе "degraded"
    overall_status = "ok" if (ch_ok and redis_ok) else "degraded"

    return {
        "status": overall_status,
        "services": {
            "clickhouse": {"ok": ch_ok, "error": ch_error},
            "redis": {"ok": redis_ok, "error": redis_error},
        },
    }