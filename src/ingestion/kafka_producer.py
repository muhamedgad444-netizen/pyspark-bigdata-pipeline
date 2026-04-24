"""
Kafka Producer — Simulates real-time streaming of NYC Taxi rides.

Reads rows from the raw CSV files and publishes them one-by-one
to a Kafka topic ('taxi-rides') to demonstrate streaming ingestion.
"""
import os
import sys
import csv
import json
import time
from kafka import KafkaProducer

# ── Configuration ──────────────────────────────────────────────
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
TOPIC = "taxi-rides"
RATE_LIMIT = 100  # rows per second (adjust for demo speed)

PROJECT_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
DATA_DIR = os.path.join(PROJECT_ROOT, 'data', 'raw')

# ── Helpers ────────────────────────────────────────────────────
def get_csv_files():
    """Return sorted list of CSV files in the raw data directory."""
    files = [
        os.path.join(DATA_DIR, f)
        for f in sorted(os.listdir(DATA_DIR))
        if f.endswith('.csv')
    ]
    if not files:
        print("ERROR: No CSV files found in data/raw/. Run download_tlc_data.py first.")
        sys.exit(1)
    return files


def create_producer():
    """Create and return a KafkaProducer instance."""
    print(f"Connecting to Kafka at {KAFKA_BOOTSTRAP}...")
    try:
        producer = KafkaProducer(
            bootstrap_servers=KAFKA_BOOTSTRAP,
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            acks='all',
            retries=3,
        )
        print("Connected to Kafka successfully!")
        return producer
    except Exception as e:
        print(f"ERROR: Could not connect to Kafka: {e}")
        print("Make sure Kafka is running (docker-compose up -d)")
        sys.exit(1)


def stream_csv(producer, csv_path, max_rows=10000):
    """
    Stream rows from a CSV file to Kafka topic.
    
    Args:
        producer: KafkaProducer instance
        csv_path: Path to CSV file
        max_rows: Maximum rows to stream per file (for demo)
    """
    filename = os.path.basename(csv_path)
    print(f"\nStreaming from {filename} → topic '{TOPIC}'...")
    
    sent = 0
    with open(csv_path, 'r', encoding='utf-8') as f:
        reader = csv.DictReader(f)
        for row in reader:
            if sent >= max_rows:
                break
            
            # Send the row as a JSON message
            producer.send(TOPIC, value=row)
            sent += 1
            
            # Rate limiting
            if sent % RATE_LIMIT == 0:
                producer.flush()
                time.sleep(1)
                sys.stdout.write(f"\r  Sent {sent:,} / {max_rows:,} rows")
                sys.stdout.flush()
    
    producer.flush()
    print(f"\n  Finished: sent {sent:,} rows from {filename}")
    return sent


# ── Main ───────────────────────────────────────────────────────
def main():
    print("=" * 60)
    print("  Kafka Taxi-Ride Producer (Streaming Simulation)")
    print("=" * 60)
    
    csv_files = get_csv_files()
    producer = create_producer()
    
    total_sent = 0
    for csv_path in csv_files:
        total_sent += stream_csv(producer, csv_path, max_rows=10000)
    
    producer.close()
    print(f"\n{'=' * 60}")
    print(f"  Total rows streamed: {total_sent:,}")
    print("=" * 60)


if __name__ == "__main__":
    main()
