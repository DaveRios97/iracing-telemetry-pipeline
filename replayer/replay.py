import os
import time
import json
import csv
import configparser
import logging
from kafka import KafkaProducer

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[logging.StreamHandler()]
)

def load_config():
    """Load configuration parameters from config.ini."""
    config = configparser.ConfigParser()
    config_file = os.path.join(os.path.dirname(__file__), "config.ini")
    
    if not os.path.exists(config_file):
        raise FileNotFoundError(f"Configuration file not found at {config_file}")
        
    config.read(config_file)
    return config


class TelemetryReplayer:
    """Reads historical CSV telemetry and replays it to Kafka at specified cadence."""
    def __init__(self, bootstrap_server, topic, buffer_size=10):
        self.topic = topic
        self.buffer_size = buffer_size
        self.buffer = []
        self.batch_count = 0
        
        logging.info(f"[REPLAYER] Connecting to Kafka broker at {bootstrap_server}...")
        self.producer = KafkaProducer(
            bootstrap_servers=[bootstrap_server],
            value_serializer=lambda v: json.dumps(v).encode('utf-8')
        )
        logging.info("[REPLAYER] Successfully connected to Kafka.")

    def add(self, payload):
        """Add sample to buffer and flush if batch size reached or lap boundary crossed."""
        self.buffer.append(payload)
        if payload.get('lap_crossed', False) or len(self.buffer) >= self.buffer_size:
            self.flush()

    def flush(self):
        """Send current buffer of samples to Kafka topic."""
        if not self.buffer:
            return
            
        self.batch_count += 1
        is_deadband = any(p.get('lap_crossed') for p in self.buffer)
        flush_type = "DEADBAND" if is_deadband else "BATCH"
        
        self.producer.send(self.topic, value=self.buffer)
        logging.info(f"[REPLAYER] {flush_type} Flush #{self.batch_count} sent ({len(self.buffer)} samples).")
        self.buffer = []

    def close(self):
        """Flush remaining buffer and close producer connection."""
        self.flush()
        self.producer.flush()
        self.producer.close()
        logging.info("[REPLAYER] Producer closed.")


def run_replay():
    config = load_config()
    bootstrap_server = config.get("KAFKA", "bootstrap_server", fallback="localhost:9092")
    topic = config.get("KAFKA", "topic", fallback="iracing_telemetry")
    
    csv_rel_path = config.get("REPLAY", "csv_path", fallback="sample_data/sample_race_5laps.csv")
    csv_path = os.path.join(os.path.dirname(__file__), csv_rel_path)
    sample_rate_hz = config.getfloat("REPLAY", "sample_rate_hz", fallback=10.0)
    buffer_size = config.getint("REPLAY", "buffer_size", fallback=10)
    
    if not os.path.exists(csv_path):
        raise FileNotFoundError(f"Telemetry CSV file not found at {csv_path}")

    replayer = TelemetryReplayer(bootstrap_server, topic, buffer_size=buffer_size)
    sleep_interval = 1.0 / sample_rate_hz
    prev_lap = 0

    logging.info(f"[REPLAYER] Starting replay of {csv_path} at {sample_rate_hz} Hz...")

    try:
        with open(csv_path, mode='r', encoding='utf-8') as f:
            reader = csv.DictReader(f)
            for row in reader:
                current_lap = int(float(row['lap']))
                payload = {
                    'session_time': float(row['session_time']),
                    'lap': current_lap,
                    'fuel': float(row['fuel']),
                    'steering': float(row['steering']),
                    'throttle': float(row['throttle']),
                    'brake': float(row['brake']),
                    'temp_lf': float(row['temp_lf']),
                    'temp_rf': float(row['temp_rf']),
                    'temp_lr': float(row['temp_lr']),
                    'temp_rr': float(row['temp_rr']),
                    'lap_dist_pct': float(row['lap_dist_pct']),
                }

                # Event-driven deadband detection for lap crossing
                if prev_lap > 0 and current_lap > prev_lap:
                    payload['lap_time'] = float(row.get('lap_time', 0))
                    payload['lap_crossed'] = True

                prev_lap = current_lap
                replayer.add(payload)
                time.sleep(sleep_interval)

    except KeyboardInterrupt:
        logging.info("[REPLAYER] Interrupted by user.")
    finally:
        replayer.close()
        logging.info("[REPLAYER] Telemetry replay completed.")


if __name__ == "__main__":
    run_replay()
