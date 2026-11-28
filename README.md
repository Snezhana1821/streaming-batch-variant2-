# Практическая №2 — вариант 2: Streaming vs Batch

Учебный проект Kappa: **IoT generator → Redpanda (Kafka API) → Python consumer → PostgreSQL → SQL batch report**.

## Что демонстрирует проект

- потоковая доставка сообщений через Kafka-совместимый брокер;
- `event_time` отдельно от `received_at`;
- неупорядоченные event-time метки и повторная отправка одного события;
- идемпотентная запись в PostgreSQL по `event_id`;
- commit PostgreSQL перед подтверждением конкретного Kafka offset;
- batch-агрегация сохранённой истории SQL-запросом.

## Требования

- Docker Desktop для macOS (Apple Silicon поддерживается Docker Desktop);
- терминал с `docker compose`.

## Быстрый запуск

```bash
docker compose up -d --build
docker compose ps
docker ps

docker compose --profile tools run --rm producer

docker compose logs --tail=100 worker

docker compose exec postgres psql -U demo -d events -c "SELECT COUNT(*) FROM raw_events;"
docker compose exec -T postgres psql -U demo -d events -f /sql/daily_report.sql
```

После первого запуска генератора на пустой БД ожидается **12 уникальных строк**, хотя producer отправляет 13 сообщений: одно сообщение повторяется с тем же `event_id`. При каждом новом запуске producer генерирует новые UUID, поэтому число строк увеличивается ещё на 12.

## Проверки

```bash
# Дублей по первичному ключу быть не должно
docker compose exec postgres psql -U demo -d events -c "SELECT event_id, COUNT(*) FROM raw_events GROUP BY event_id HAVING COUNT(*) > 1;"

# Посмотреть event-time, processing/received-time и лаг
docker compose exec postgres psql -U demo -d events -c "SELECT event_id, event_time, received_at, received_at - event_time AS delivery_lag FROM raw_events ORDER BY received_at DESC LIMIT 10;"

# Последние события
docker compose exec postgres psql -U demo -d events -c "SELECT event_id, device_id, event_time, received_at, value FROM raw_events ORDER BY received_at DESC LIMIT 20;"
```

## Остановка и очистка

```bash
docker compose down
```

Чтобы удалить также PostgreSQL и Redpanda volumes (данные будут потеряны):

```bash
docker compose down -v
```

## Ограничения демо

- Это **at-least-once + идемпотентный sink**, а не сквозной exactly-once между Kafka и PostgreSQL.
- Генератор создаёт неупорядоченные `event_time`, но не моделирует искусственную сетевую задержку.
- Watermark, Flink, side output и Lakehouse-компоненты не развёрнуты; они описаны в отчёте как возможное промышленное расширение.
- Пароль БД `demo_pass` предназначен только для локального учебного примера.

## Файлы

- `architecture.drawio` — редактируемая схема;
- `architecture.png` — схема для просмотра;
- `отчет.md` — отчёт (заполнить ФИО и любимый десерт);
- `docker-compose.yml` — сервисы;
- `app/consumer.py`, `app/producer.py` — обработчик и генератор;
- `sql/daily_report.sql` — пакетная аналитика.
