# Events Ingestion Service

FastAPI-приложение для приема пользовательских событий и отправки их в Kafka.

## Структура

```text
api/v1/          маршруты
db/              подключения к Kafka и будущим хранилищам
utils/           auth, enrichment, partition key
schemas/         Pydantic-схемы
tests/           тесты
core/settings.py настройки приложения
main.py          точка входа FastAPI
etl_service/     ETL Kafka -> ClickHouse
```

## Запуск локально

```bash
pip install -r requirements-dev.txt
python main.py
```

## Запуск через Docker Compose

```bash
cp .env.example .env
docker compose up --build
```

Приложение всегда использует Kafka producer. Для запуска нужен доступный Kafka broker из `KAFKA__BOOTSTRAP_SERVERS`.

Настройки разбиты по сущностям в `core/settings.py`:

```text
PYTHON_IMAGE
APP_RESTART_POLICY
APP__NAME
APP__ENV
APP__DEBUG
APP__HOST
APP__PORT
API__V1_PREFIX
API__API_KEYS
KAFKA__BOOTSTRAP_SERVERS
KAFKA__TOPIC_RAW
KAFKA__CLIENT_ID
KAFKA__GROUP_ID
KAFKA__AUTO_OFFSET_RESET
KAFKA__ENABLE_AUTO_COMMIT
KAFKA__POLL_TIMEOUT_SECONDS
LIMITS__MAX_BATCH_SIZE
LIMITS__MAX_EVENT_PROPERTIES_SIZE_BYTES
CLICKHOUSE__HOST
CLICKHOUSE__PORT
CLICKHOUSE__USERNAME
CLICKHOUSE__PASSWORD
CLICKHOUSE__DATABASE
CLICKHOUSE__TABLE
CLICKHOUSE__SECURE
ETL__INSERT_BATCH_SIZE
ETL__FLUSH_INTERVAL_SECONDS
ETL__CREATE_TABLE
```

## ETL Kafka -> ClickHouse

ETL-сервис читает события из Kafka topic `KAFKA__TOPIC_RAW` и вставляет их в ClickHouse пачками.

Размер пачки задается переменной:

```text
ETL__INSERT_BATCH_SIZE=1000
```

Чтобы при низком потоке сообщения не лежали в памяти слишком долго, есть flush по времени:

```text
ETL__FLUSH_INTERVAL_SECONDS=5.0
```

Локальный запуск ETL:

```bash
python -m etl_service.main
```

## Пример запроса

```bash
curl -X POST http://localhost:8000/api/v1/events \
  -H 'Content-Type: application/json' \
  -H 'X-API-Key: local-dev-token' \
  -d '{
    "type": "page_view",
    "timestamp": "2026-05-01T12:00:00Z",
    "anonymous_id": "anon-1",
    "properties": {
      "url": "https://example.com"
    }
  }'
```
