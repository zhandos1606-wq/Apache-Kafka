# Используем Python 3.13
FROM python:3.13-slim

# Рабочая директория внутри контейнера
WORKDIR /app

# Настройки Python
ENV PYTHONDONTWRITEBYTECODE=1
ENV PYTHONUNBUFFERED=1

# Устанавливаем зависимости
COPY requirements.txt .

RUN python -m pip install --no-cache-dir --upgrade pip \
    && python -m pip install --no-cache-dir -r requirements.txt

# Копируем исходный код приложения
COPY app/ ./app/

# Запускаем Faust Worker
CMD ["faust", "-A", "app.main:app", "worker", "-l", "info"]