"""
Simulates IoT devices and publishes JSON messages to Kafka.
Run: python producer.py
"""
import json
import random
import time
import uuid
from datetime import datetime, timezone

from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable

KAFKA_SERVER = "localhost:9092"
TOPIC = "sensor-data"


def create_event(counter):
    """Create V1 and V2 events, plus occasional unexpected fields."""
    version = 1 if counter % 2 == 0 else 2

    event = {
        "event_id": str(uuid.uuid4()),
        "device_id": f"IOT{random.randint(101, 105)}",
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "temperature": round(random.uniform(20, 40), 2),
        "humidity": round(random.uniform(30, 80), 2),
        "schema_version": version,
    }

    if version == 2:
        event["pressure"] = round(random.uniform(990, 1030), 2)
        event["location"] = random.choice(["Mumbai", "Pune", "Kolhapur"])

    # Simulate a future firmware adding a field not yet known to the pipeline.
    if counter % 5 == 0:
        event["battery_voltage"] = round(random.uniform(3.2, 4.2), 2)

    return event


def main():
    print("Connecting to Kafka...")
    producer = None

    for attempt in range(10):
        try:
            producer = KafkaProducer(
                bootstrap_servers=KAFKA_SERVER,
                value_serializer=lambda value: json.dumps(value).encode("utf-8"),
                retries=5,
            )
            break
        except NoBrokersAvailable:
            print("Kafka is not ready yet. Retrying in 3 seconds...")
            time.sleep(3)

    if producer is None:
        raise RuntimeError("Could not connect to Kafka. Check Docker containers.")

    print(f"Sending IoT events to topic '{TOPIC}'. Press Ctrl+C to stop.")
    counter = 1

    try:
        while True:
            event = create_event(counter)
            producer.send(TOPIC, value=event)
            producer.flush()
            print("SENT:", json.dumps(event))
            counter += 1
            time.sleep(2)
    except KeyboardInterrupt:
        print("\nProducer stopped.")
    finally:
        producer.close()


if __name__ == "__main__":
    main()
