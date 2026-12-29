from pathlib import Path
from pydantic_settings import BaseSettings, SettingsConfigDict

# Вычисляем абсолютный путь к корневому файлу .env (на 2 уровня выше папки app/)
# api/app/config.py -> parent (app) -> parent (api) -> parent (корень проекта)
ROOT_ENV_PATH = Path(__file__).resolve().parent.parent.parent / ".env"


class Settings(BaseSettings):
    """
    Централизованные настройки API.
    Pydantic автоматически прочитает переменные из системного окружения или корневого .env
    (регистр имен не важен: CLICKHOUSE_HOST мапится в clickhouse_host).
    """

    model_config = SettingsConfigDict(
        env_file=ROOT_ENV_PATH,
        env_file_encoding="utf-8",
        extra="ignore",  # Игнорируем чужие переменные из .env (например, HELIUS_API_KEY)
    )

    # Настройки ClickHouse (дефолт localhost удобен для локальной отладки из Windows)
    clickhouse_host: str = "localhost"
    clickhouse_port: int = 8123       # Стандартный HTTP-порт ClickHouse
    clickhouse_user: str = "pump_user"
    clickhouse_password: str = "pump_pass"
    clickhouse_db: str = "pumpfun"

    # Настройки Redis
    redis_host: str = "localhost"
    redis_port: int = 6379
    redis_db: int = 0


# Создаем единый экземпляр настроек для импорта в другие модули
settings = Settings()