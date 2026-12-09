"""
Consumes Kafka JSON events, detects schema drift, validates/transforms data,
and writes micro-batches to PostgreSQL.

Run: python consumer.py
"""
import json
import logging
import time
from datetime import datetime, timezone

import psycopg2
from psycopg2.extras import Json, execute_values
from kafka import KafkaConsumer
from kafka.errors import NoBrokersAvailable

KAFKA_SERVER = "localhost:9092"
TOPIC = "sensor-data"
GROUP_ID = "iot-schema-drift-consumer"

DB_CONFIG = {
    "host": "localhost",
    "port": 5432,
    "dbname": "iot_warehouse",
    "user": "iot_user",
    "password": "iot_password",
}

BATCH_SIZE = 10
FLUSH_SECONDS = 5

# Fields supported by each known schema version.
SCHEMA_FIELDS = {
    1: {"event_id", "device_id", "timestamp", "temperature",
        "humidity", "schema_version"},
    2: {"event_id", "device_id", "timestamp", "temperature",
        "humidity", "pressure", "location", "schema_version"},
}
REQUIRED_FIELDS = {"event_id", "device_id", "timestamp",
                   "temperature", "humidity"}

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)


def connect_database():
    """Connect to PostgreSQL and create tables if they do not exist."""
    connection = psycopg2.connect(**DB_CONFIG)
    connection.autocommit = False

    with connection.cursor() as cursor:
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS sensor_records (
                event_id TEXT PRIMARY KEY,
                device_id TEXT NOT NULL,
                event_timestamp TIMESTAMPTZ NOT NULL,
                temperature DOUBLE PRECISION NOT NULL,
                humidity DOUBLE PRECISION NOT NULL,
                pressure DOUBLE PRECISION,
                location TEXT,
                schema_version INTEGER NOT NULL,
                extra_fields JSONB NOT NULL DEFAULT '{}'::jsonb,
                ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            )
        """)

        cursor.execute("""
            CREATE TABLE IF NOT EXISTS schema_changes (
                field_name TEXT PRIMARY KEY,
                first_seen TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                last_seen TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                occurrences INTEGER NOT NULL DEFAULT 1,
                example_value JSONB
            )
        """)

        cursor.execute("""
            CREATE TABLE IF NOT EXISTS dead_letter (
                event_id TEXT PRIMARY KEY,
                raw_payload JSONB NOT NULL,
                error_message TEXT NOT NULL,
                failed_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            )
        """)

    connection.commit()
    logging.info("PostgreSQL connected and tables are ready.")
    return connection


def parse_timestamp(value):
    """Convert ISO timestamp text to a timezone-aware datetime."""
    if not isinstance(value, str):
        raise ValueError("timestamp must be a string")

    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed


def validate_and_transform(event):
    """
    Validate core fields, cast types, normalize text, and detect unknown fields.
    Returns (transformed_record, schema_changes).
    """
    if not isinstance(event, dict):
        raise ValueError("JSON event must be an object")

    missing = REQUIRED_FIELDS - set(event.keys())
    if missing:
        raise ValueError(f"Missing required fields: {sorted(missing)}")

    version = int(event.get("schema_version", 1))
    known_fields = SCHEMA_FIELDS.get(version)

    if known_fields is None:
        # Unknown schema version: keep required fields working and preserve
        # all fields outside the stable core columns in extra_fields.
        logging.warning("Unknown schema version %s; using flexible handling.", version)
        known_fields = REQUIRED_FIELDS | {"schema_version", "pressure", "location"}

    unknown_fields = set(event.keys()) - known_fields
    changes = [
        (field, event[field])
        for field in sorted(unknown_fields)
    ]

    event_id = str(event["event_id"]).strip()
    device_id = str(event["device_id"]).strip().upper()

    if not event_id:
        raise ValueError("event_id cannot be empty")
    if not device_id:
        raise ValueError("device_id cannot be empty")

    temperature = float(event["temperature"])
    humidity = float(event["humidity"])
    pressure = event.get("pressure")
    pressure = float(pressure) if pressure is not None else None
    location = event.get("location")
    location = str(location).strip() if location is not None else None

    if not -50 <= temperature <= 100:
        raise ValueError("temperature must be between -50 and 100")
    if not 0 <= humidity <= 100:
        raise ValueError("humidity must be between 0 and 100")

    # Preserve unrecognized fields so a new firmware field is not lost.
    extra_fields = {field: event[field] for field in unknown_fields}

    record = (
        event_id,
        device_id,
        parse_timestamp(event["timestamp"]),
        temperature,
        humidity,
        pressure,
        location,
        version,
        Json(extra_fields),
    )
    return record, changes


def flush_batch(connection, consumer, valid_records, changes, rejected_records):
    """Write one micro-batch in a transaction, then commit Kafka offsets."""
    if not valid_records and not rejected_records and not changes:
        return

    try:
        with connection.cursor() as cursor:
            if valid_records:
                execute_values(cursor, """
                    INSERT INTO sensor_records
                    (event_id, device_id, event_timestamp, temperature, humidity,
                     pressure, location, schema_version, extra_fields)
                    VALUES %s
                    ON CONFLICT (event_id) DO NOTHING
                """, valid_records)

            for field_name, example_value in changes:
                cursor.execute("""
                    INSERT INTO schema_changes
                    (field_name, example_value)
                    VALUES (%s, %s)
                    ON CONFLICT (field_name) DO UPDATE SET
                        last_seen = NOW(),
                        occurrences = schema_changes.occurrences + 1,
                        example_value = EXCLUDED.example_value
                """, (field_name, Json(example_value)))

            if rejected_records:
                cursor.executemany("""
                    INSERT INTO dead_letter (event_id, raw_payload, error_message)
                    VALUES (%s, %s, %s)
                    ON CONFLICT (event_id) DO NOTHING
                """, rejected_records)

        connection.commit()

        # Commit Kafka offsets only after the database transaction succeeds.
        consumer.commit()
        logging.info(
            "Micro-batch saved: %s valid, %s rejected, %s schema changes.",
            len(valid_records), len(rejected_records), len(changes)
        )
        if changes:
            logging.warning("SCHEMA DRIFT DETECTED: %s",
                            sorted({field for field, _ in changes}))
        if rejected_records:
            logging.error("DATA QUALITY ALERT: %s event(s) rejected.",
                          len(rejected_records))

    except Exception:
        connection.rollback()
        logging.exception("Batch write failed. Kafka offsets were not committed.")
        raise

    valid_records.clear()
    changes.clear()
    rejected_records.clear()


def main():
    connection = connect_database()

    logging.info("Connecting to Kafka...")
    consumer = None
    for _ in range(10):
        try:
            consumer = KafkaConsumer(
                TOPIC,
                bootstrap_servers=KAFKA_SERVER,
                group_id=GROUP_ID,
                auto_offset_reset="earliest",
                enable_auto_commit=False,
                value_deserializer=lambda value: json.loads(value.decode("utf-8")),
                consumer_timeout_ms=1000,
            )
            break
        except NoBrokersAvailable:
            logging.warning("Kafka not ready. Retrying in 3 seconds...")
            time.sleep(3)

    if consumer is None:
        connection.close()
        raise RuntimeError("Could not connect to Kafka.")

    logging.info("Consumer started. Waiting for sensor events...")
    valid_records = []
    changes = []
    rejected_records = []
    last_flush = time.time()

    try:
        while True:
            message = consumer.poll(timeout_ms=1000, max_records=100)

            for partition_messages in message.values():
                for msg in partition_messages:
                    event = msg.value
                    try:
                        record, detected_changes = validate_and_transform(event)
                        valid_records.append(record)
                        changes.extend(detected_changes)
                        logging.info(
                            "VALID event | device=%s | schema=v%s",
                            record[1], record[7]
                        )
                    except (ValueError, TypeError, KeyError) as error:
                        logging.error("Rejected event: %s | payload=%s", error, event)
                        fallback_id = str(event.get("event_id", f"invalid-{msg.offset}")) \
                            if isinstance(event, dict) else f"invalid-{msg.offset}"
                        rejected_records.append(
                            (fallback_id, Json(event), str(error))
                        )

            batch_count = len(valid_records) + len(rejected_records)
            if batch_count >= BATCH_SIZE or time.time() - last_flush >= FLUSH_SECONDS:
                flush_batch(connection, consumer, valid_records, changes,
                            rejected_records)
                last_flush = time.time()

    except KeyboardInterrupt:
        logging.info("Stopping consumer...")
        flush_batch(connection, consumer, valid_records, changes,
                    rejected_records)
    finally:
        consumer.close()
        connection.close()
        logging.info("Consumer and database connection closed.")


if __name__ == "__main__":
    main()
