"""Rejoue le CSV réel MetroPT-3 dans le topic Kafka `metro.telemetry`.

Télécharger d'abord : https://archive.ics.uci.edu/dataset/791/metropt+3+dataset (CC BY 4.0)
  python -m simulator.metropt_replay data/MetroPT3.csv --rate 500
"""
import argparse
import csv
import json
import os
import time

from kafka import KafkaProducer


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("csv_path")
    ap.add_argument("--rate", type=int, default=500, help="messages par seconde")
    args = ap.parse_args()
    producer = KafkaProducer(bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP", "kafka:9092"),
                             value_serializer=lambda v: json.dumps(v).encode())
    with open(args.csv_path, newline="") as f:
        for n, row in enumerate(csv.DictReader(f), 1):
            producer.send("metro.telemetry", row)
            if n % args.rate == 0:
                producer.flush()
                time.sleep(1)
    producer.flush()


if __name__ == "__main__":
    main()
