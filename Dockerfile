FROM python:3.12-slim

LABEL authors="VsevolodDatadevArch"

# Установка зависимостей системы
RUN apt-get update && apt-get install -y \
    build-essential \
    libssl-dev \
    libffi-dev \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

# Установка рабочей директории
WORKDIR /app

# Копирование файлов проекта
COPY . /app

# Установка зависимостей Python
RUN pip install --no-cache-dir -r requirements.txt

# Указание портов для приложения
EXPOSE 8080

# Запуск приложения
CMD ["python", "main.py"]
