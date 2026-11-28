"""Generate synthetic IoT events with out-of-order event-time and a duplicate."""
import json
import os
import time
import uuid
from datetime import datetime, timedelta, timezone

from kafka import KafkaProducer

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:19092")
TOPIC = os.getenv("KAFKA_TOPIC", "iot-events")


def main():
    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP,
        value_serializer=lambda value: json.dumps(value).encode("utf-8"),
        retries=10,
        acks="all",
    )
    now = datetime.now(timezone.utc)
    # Deliberately non-monotonic event-time values: a newer event is followed
    # by older event timestamps. This simulates late/out-of-order event data.
    minute_offsets = [0, 27, 3, 33, 6, 24, 9, 30, 12, 21, 15, 18]
    events = []
    for i, minutes_ago in enumerate(minute_offsets):
        event_time = now - timedelta(minutes=minutes_ago)
        events.append({
            "event_id": str(uuid.uuid4()),
            "device_id": f"sensor-{(i % 3) + 1}",
            "event_time": event_time.isoformat().replace("+00:00", "Z"),
            "event_type": "temperature",
            "value": round(18 + i * 0.7, 2),
        })

    for event in events:
        producer.send(TOPIC, event)
        time.sleep(0.15)

    # Redeliver one event with exactly the same ID to test idempotency.
    producer.send(TOPIC, events[3])
    producer.flush()
    producer.close()
    print(
        f"Sent {len(events)} unique events and 1 duplicate to {TOPIC}; "
        "event_time order was deliberately shuffled."
    )


if __name__ == "__main__":
    main()
