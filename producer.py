"""Sample campus check-in event producer for TP06 (Motaz Ounissi)."""
import argparse
import json
import time
from datetime import datetime, timedelta, timezone

from kafka import KafkaProducer

BOOTSTRAP_SERVERS = "localhost:9092"
TOPIC = "campus-events"
DEPARTMENTS = ["Computer Science", "Mathematics", "Physics", "Biology"]


def make_event(index: int) -> dict:
    # Deliberately vary event times to demonstrate event-time/out-of-order data.
    event_time = datetime.now(timezone.utc) - timedelta(seconds=(index % 5) * 12)
    return {
        "studentId": f"S{index + 1:03d}",
        "department": DEPARTMENTS[index % len(DEPARTMENTS)],
        "eventType": "check-in",
        "timestamp": event_time.isoformat(timespec="seconds").replace("+00:00", "Z"),
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Send campus check-in events to Kafka.")
    parser.add_argument("--count", type=int, default=7, help="number of events to send")
    parser.add_argument("--delay", type=float, default=0.5, help="seconds between events")
    args = parser.parse_args()

    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        value_serializer=lambda value: json.dumps(value).encode("utf-8"),
        key_serializer=lambda key: key.encode("utf-8"),
    )
    try:
        for i in range(max(0, args.count)):
            event = make_event(i)
            producer.send(TOPIC, key=event["department"], value=event)
            print("Sent:", json.dumps(event, ensure_ascii=False))
            time.sleep(max(0, args.delay))
        producer.flush()
        print(f"Finished: sent {args.count} event(s) to {TOPIC}.")
    finally:
        producer.close()


if __name__ == "__main__":
    main()
