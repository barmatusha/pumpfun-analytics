import clickhouse_connect
from clickhouse_connect.driver.client import Client as ClickHouseClient
import redis

from app.config import settings


def get_ch_client() -> ClickHouseClient:
    """
    Создает и возвращает новый HTTP-клиент ClickHouse.
    В clickhouse-connect рекомендуется создавать отдельный экземпляр клиента
    на каждый HTTP-запрос во избежание конфликтов параллельных сессий.
    """
    return clickhouse_connect.get_client(
        host=settings.clickhouse_host,
        port=settings.clickhouse_port,
        username=settings.clickhouse_user,
        password=settings.clickhouse_password,
        database=settings.clickhouse_db,
        connect_timeout=5,
    )


# Пул соединений для Redis потокобезопасен — создаем его один раз при старте
redis_pool = redis.ConnectionPool(
    host=settings.redis_host,
    port=settings.redis_port,
    db=settings.redis_db,
    decode_responses=True,  # Автоматически декодирует байты b"..." в обычные строки str
    socket_connect_timeout=3,
)


def get_redis_client() -> redis.Redis:
    """Возвращает клиент Redis, использующий общий пул соединений."""
    return redis.Redis(connection_pool=redis_pool)