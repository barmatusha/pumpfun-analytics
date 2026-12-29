# Легковесный официальный образ Python
FROM python:3.12-slim

# Не создаем .pyc файлы и сразу выводим логи в консоль Docker без буферизации
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

# Рабочая директория внутри контейнера
WORKDIR /app

# Сначала копируем только список зависимостей: Docker закэширует этот слой
# и не будет переустанавливать пакеты при каждом изменении кода в папке app/
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Копируем исходный код приложения (/app/app/...)
COPY app ./app

# Документируем порт API
EXPOSE 8000

# Запускаем Uvicorn на 0.0.0.0, чтобы принимать трафик внутри сети Docker и с хоста.
# Настройки подключения к БД придут через секцию environment в docker-compose.yml.
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000"]