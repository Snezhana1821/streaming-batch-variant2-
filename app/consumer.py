"""Kafka-compatible stream consumer with an idempotent PostgreSQL sink.

Delivery model: at-least-once from Kafka + idempotent INSERT by event_id.
This is not a distributed exactly-once transaction across Kafka and PostgreSQL.
"""
import json
import os
import time
from datetime import datetime, timezone

import psycopg2
from kafka import KafkaConsumer
from kafka.errors import KafkaError
from kafka.structs import OffsetAndMetadata, TopicPartition

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:19092")
TOPIC = os.getenv("KAFKA_TOPIC", "iot-events")
GROUP = os.getenv("KAFKA_GROUP_ID", "iot-postgres-writer")


def connect_db():
    """Wait until PostgreSQL is ready and ensure the event table exists."""
    while True:
        try:
            conn = psycopg2.connect(
                host=os.getenv("DB_HOST", "localhost"),
                dbname=os.getenv("DB_NAME", "events"),
                user=os.getenv("DB_USER", "demo"),
                password=os.getenv("DB_PASSWORD", "demo_pass"),
                connect_timeout=5,
            )
            conn.autocommit = False
            with conn.cursor() as cur:
                cur.execute("""
                    CREATE TABLE IF NOT EXISTS raw_events (
                        event_id TEXT PRIMARY KEY,
                        device_id TEXT NOT NULL,
                        event_time TIMESTAMPTZ NOT NULL,
                        received_at TIMESTAMPTZ NOT NULL,
                        event_type TEXT NOT NULL,
                        value DOUBLE PRECISION,
                        payload JSONB NOT NULL
                    )
                """)
            conn.commit()
            print("PostgreSQL is ready; raw_events table exists", flush=True)
            return conn
        except Exception as exc:
            print(f"Waiting for PostgreSQL: {exc}", flush=True)
            time.sleep(3)


def parse_event(event):
    """Validate the required event fields and normalize event_time to UTC."""
    required = ("event_id", "device_id", "event_time", "event_type")
    missing = [key for key in required if not event.get(key)]
    if missing:
        raise ValueError(f"Missing required event fields: {missing}")
    parsed = datetime.fromisoformat(event["event_time"].replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        raise ValueError("event_time must include a timezone")
    return parsed.astimezone(timezone.utc)


def main():
    db = connect_db()
    consumer = None
    while True:
        try:
            consumer = KafkaConsumer(
                TOPIC,
                bootstrap_servers=BOOTSTRAP,
                group_id=GROUP,
                enable_auto_commit=False,
                auto_offset_reset="earliest",
                value_deserializer=lambda raw: json.loads(raw.decode("utf-8")),
                max_poll_records=1,
                consumer_timeout_ms=1000,
            )
            print(f"Consuming topic={TOPIC} broker={BOOTSTRAP}", flush=True)
            while True:
                for message in consumer:
                    event = message.value
                    received_at = datetime.now(timezone.utc)
                    event_time = parse_event(event)
                    try:
                        with db.cursor() as cur:
                            cur.execute("""
                                INSERT INTO raw_events
                                (event_id, device_id, event_time, received_at,
                                 event_type, value, payload)
                                VALUES (%s, %s, %s, %s, %s, %s, %s::jsonb)
                                ON CONFLICT (event_id) DO NOTHING
                            """, (
                                event["event_id"], event["device_id"], event_time,
                                received_at, event["event_type"], event.get("value"),
                                json.dumps(event),
                            ))
                            inserted = cur.rowcount
                        # First commit the durable sink, then this exact Kafka offset.
                        db.commit()
                        tp = TopicPartition(message.topic, message.partition)
                        consumer.commit({tp: OffsetAndMetadata(message.offset + 1, "", -1)})
                        print(
                            f"event_id={event['event_id']} device={event['device_id']} "
                            f"inserted={bool(inserted)} event_time={event_time.isoformat()} "
                            f"received_at={received_at.isoformat()}",
                            flush=True,
                        )
                    except Exception:
                        db.rollback()
                        raise
                time.sleep(0.2)
        except Exception as exc:
            print(f"Consumer reconnecting after error: {exc}", flush=True)
            try:
                if consumer is not None:
                    consumer.close()
            except Exception:
                pass
            time.sleep(3)


if __name__ == "__main__":
    main()
