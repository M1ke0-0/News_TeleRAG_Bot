# 🤖 TELERAGICH

![Python](https://img.shields.io/badge/Python-3.12-blue?logo=python&logoColor=white)
![Aiogram](https://img.shields.io/badge/Aiogram-3.x-2ca5e0?logo=telegram&logoColor=white)
![ChromaDB](https://img.shields.io/badge/ChromaDB-Vector%20Store-orange)
![Alembic](https://img.shields.io/badge/Alembic-Migrations-red)

**TELERAGICH** — это умный Telegram-бот, который служит вашим личным новостным аналитиком. Он объединяет возможности **Userbot** (для скрапинга постов из каналов) и **RAG** (Retrieval-Augmented Generation) для ответов на вопросы по содержанию этих каналов.

## ✨ Ключевые возможности

-   🕵️ **Скрапинг каналов**: Автоматический сбор сообщений из указанных Telegram-каналов (используя Pyrogram).
-   🧠 **RAG (Умный поиск)**: Индексация постов в векторную базу данных (ChromaDB) и генерация ответов с помощью LLM (Mistral/OpenRouter).
-   🗣️ **Контекстные ответы**: Бот не придумывает, а отвечает строго по фактам из собранных новостей.
-   🛡️ **Безопасность**:
    -   Защита от HTML-инъекций (экранирование имен и контента).
    -   Fallback-механизм: автоматическая отправка текста, если HTML-разметка повреждена.
    -   Отсутствие логов с чувствительными данными (API Keys).
-   🔁 **Миграции БД**: Управление структурой базы данных через **Alembic**.
-   ✅ **Тесты**: Покрытие ключевого функционала Unit и Integration тестами (`pytest`).

## 🛠️ Технологический стек

-   **Язык**: Python 3.12
-   **Telegram API**: `aiogram` (Bot API), `pyrogram` (User API/Scraper)
-   **Database**: `aiosqlite` (Async SQLite)
-   **Migrations**: `alembic` + `sqlalchemy`
-   **Vector DB**: `chromadb`
-   **LLM**: `mistralai` / `openai` client (via OpenRouter)
-   **Config**: `pydantic-settings`
-   **Testing**: `pytest`, `pytest-asyncio`

## 🚀 Установка и запуск

### Предварительные требования
-   Python 3.12+
-   Аккаунт Telegram (для получения `API_ID` и `API_HASH`)
-   Токен бота (@BotFather)
-   Ключ от OpenRouter (Mistral или другая модель)

### 1. Клонирование и настройка
```bash
git clone https://github.com/your-username/telerag-monolith.git
cd telerag-monolith

# Создаем виртуальное окружение
python -m venv .venv
source .venv/bin/activate  # Linux/macOS
# .venv\Scripts\activate   # Windows

# Устанавливаем зависимости
pip install -r requirements.txt
```

### 2. Конфигурация (.env)
Скопируйте пример конфига и заполните свои данные:
```bash
cp env.sample .env
```
Отредактируйте `.env`:
-   `AIOGRAM_API_KEY`: Токен от @BotFather
-   `PYRO_API_ID`, `PYRO_API_HASH`: От my.telegram.org
-   `MISTRAL_API_KEY`: Ключ API для LLM
-   `SQLITE_DB_PATH`: Путь к БД (обычно `telerag.db`)

### 3. База данных (Миграции)
Проект использует **Alembic** для управления схемой БД. Перед первым запуском нужно применить миграции:
```bash
alembic upgrade head
```
Это создаст файл `telerag.db` с нужными таблицами (`users`, `channels`, `indexed_messages` и др.).

### 4. Запуск
```bash
python main.py
```

---

## 🐳 Запуск в Docker

```bash
# Сборка и запуск
docker-compose up --build -d

# Просмотр логов
docker-compose logs -f
```
*Примечание: Убедитесь, что `.env` файл заполнен перед запуском.*

---

## 💻 Разработка

### Миграции (Alembic)
Если вы меняете модели в `source/Database/models_db.py`, создайте новую миграцию:
```bash
# 1. Сгенерировать миграцию
alembic revision --autogenerate -m "описание_изменений"

# 2. Применить изменения
alembic upgrade head
```

### Тестирование
Для запуска автоматических тестов:
```bash
# Запуск всех тестов
pytest -v

# Запуск конкретного теста
pytest tests/test_database.py -v
```

## 📁 Структура проекта
```
.
├── alembic/              # Миграции БД
├── source/
│   ├── ChromaAndRAG/     # Модуль RAG и работы с векторной БД
│   ├── Database/         # Работа с SQLite и SQLAlchemy модели
│   ├── TelegramMessageScrapper/ # Userbot для скрапинга (Pyrogram)
│   ├── TgUI/             # Интерфейс бота (Aiogram)
│   ├── TeleRagService.py # Основной сервис-оркестратор
│   └── ...
├── tests/                # Тесты (Pytest)
├── main.py               # Точка входа
├── requirements.txt      # Зависимости
└── alembic.ini           # Конфиг миграций
```
