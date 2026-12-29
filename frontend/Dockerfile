FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /app

# Устанавливаем зависимости отдельным кэшируемым слоем
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Копируем модули HTTP-клиента и самого дашборда
COPY api_client.py dashboard.py ./

# Стандартный порт Streamlit
EXPOSE 8501

# Запускаем Streamlit в headless-режиме на всех интерфейсах контейнера (0.0.0.0)
CMD ["streamlit", "run", "dashboard.py", "--server.address=0.0.0.0", "--server.port=8501", "--server.headless=true"]