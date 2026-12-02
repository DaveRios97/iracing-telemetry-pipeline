import json
import logging
import os
import sys
import time
from datetime import datetime, timezone

import psycopg2
from confluent_kafka import Consumer
from psycopg2.extras import execute_values

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[logging.StreamHandler()],
)

# Configuration from environment variables with defaults
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "iracing_telemetry")
KAFKA_GROUP_ID = os.getenv("KAFKA_GROUP_ID", "telemetry_db_writers")


def require_env(name):
    """Return a required environment variable, or stop with a clear error.

    Credentials have no default value on purpose: a missing variable should
    fail loudly at startup instead of silently using a password from the code.
    """
    value = os.getenv(name)
    if not value:
        logging.critical(
            f"Missing required environment variable: {name}. Set it in .env."
        )
        sys.exit(1)
    return value


DB_HOST = os.getenv("DB_HOST", "timescaledb")
DB_PORT = os.getenv("DB_PORT", "5432")
DB_NAME = os.getenv("DB_NAME", "iracing")
DB_USER = require_env("DB_USER")
DB_PASSWORD = require_env("DB_PASSWORD")


def get_db_connection():
    """Establish database connection with exponential backoff retry logic."""
    retry_delay = 2
    max_delay = 30

    while True:
        try:
            logging.info(f"Connecting to database at {DB_HOST}:{DB_PORT}/{DB_NAME}...")
            conn = psycopg2.connect(
                host=DB_HOST,
                port=DB_PORT,
                dbname=DB_NAME,
                user=DB_USER,
                password=DB_PASSWORD,
            )
            logging.info("Successfully connected to TimescaleDB.")
            return conn
        except psycopg2.OperationalError as e:
            logging.warning(
                f"Database connection failed: {e}. Retrying in {retry_delay} seconds..."
            )
            time.sleep(retry_delay)
            retry_delay = min(retry_delay * 2, max_delay)


def create_kafka_consumer():
    """Create Kafka consumer with exponential backoff retry logic."""
    retry_delay = 2
    max_delay = 30

    while True:
        try:
            logging.info(f"Connecting to Kafka broker at {KAFKA_BOOTSTRAP_SERVERS}...")
            conf = {
                "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
                "group.id": KAFKA_GROUP_ID,
                "auto.offset.reset": "earliest",
                "enable.auto.commit": True,
            }
            consumer = Consumer(conf)
            consumer.subscribe([KAFKA_TOPIC])
            logging.info(f"Successfully subscribed to Kafka topic '{KAFKA_TOPIC}'.")
            return consumer
        except Exception as e:
            logging.warning(
                f"Kafka connection failed: {e}. Retrying in {retry_delay} seconds..."
            )
            time.sleep(retry_delay)
            retry_delay = min(retry_delay * 2, max_delay)


def parse_sample(sample):
    """
    Parse and validate a single telemetry sample tuple for database insertion.
    Matches schema of telemetry_logs table in init.sql.
    """
    sample_time = sample.get("timestamp")
    if not sample_time:
        sample_time = datetime.now(timezone.utc).isoformat()

    return (
        sample_time,
        sample.get("session_time"),
        sample.get("lap") or sample.get("lap_number"),
        sample.get("lap_time"),
        sample.get("fuel") or sample.get("fuel_level"),
        sample.get("steering") or sample.get("steering_angle"),
        sample.get("throttle"),
        sample.get("brake"),
        sample.get("temp_lf"),
        sample.get("temp_rf"),
        sample.get("temp_lr"),
        sample.get("temp_rr"),
        sample.get("lap_dist_pct"),
    )


def bulk_insert_samples(conn, records):
    """Insert a list of telemetry tuples into TimescaleDB using execute_values."""
    if not records:
        return

    insert_query = """
        INSERT INTO telemetry_logs (
            time, session_time, lap_number, lap_time, fuel_level,
            steering_angle, throttle, brake, temp_lf, temp_rf,
            temp_lr, temp_rr, lap_dist_pct
        ) VALUES %s;
    """

    try:
        with conn.cursor() as cursor:
            execute_values(cursor, insert_query, records)
        conn.commit()
        logging.info(f"Inserted {len(records)} records into telemetry_logs hypertable.")
    except Exception as e:
        conn.rollback()
        logging.error(f"Failed to insert bulk records: {e}")
        raise e


def main():
    logging.info("Starting Telemetry DB Writer microservice...")

    conn = get_db_connection()
    consumer = create_kafka_consumer()

    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                logging.error(f"Consumer error: {msg.error()}")
                continue

            try:
                payload = json.loads(msg.value().decode("utf-8"))
            except Exception as e:
                logging.error(f"Failed to decode message: {e}")
                continue

            logging.info(
                f"Received Kafka message payload: {len(payload) if isinstance(payload, list) else 1} items"
            )
            records = []

            # Handle both single JSON objects and micro-batched lists of JSON objects
            if isinstance(payload, list):
                for sample in payload:
                    records.append(parse_sample(sample))
            elif isinstance(payload, dict):
                records.append(parse_sample(payload))

            if records:
                try:
                    bulk_insert_samples(conn, records)
                except Exception:
                    # Reconnect DB if connection was dropped/broken
                    logging.warning(
                        "Re-establishing database connection after error..."
                    )
                    conn = get_db_connection()

    except KeyboardInterrupt:
        logging.info("Shutting down consumer...")
    finally:
        consumer.close()
        conn.close()
        logging.info("Telemetry DB Writer microservice stopped.")


if __name__ == "__main__":
    main()
