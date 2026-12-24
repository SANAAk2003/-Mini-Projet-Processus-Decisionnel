"""Producteur Kafka + alimentation de la base de maintenance.

  python -m simulator.simulator backfill --days 30 --step 600
  python -m simulator.simulator live --interval 5
"""
import argparse
import json
import os
import random
import time
from datetime import datetime, timedelta, timezone

import psycopg2
from kafka import KafkaProducer

from simulator import model

TOPIC = os.getenv("TELEMETRY_TOPIC", "bus.telemetry")
SALT = os.getenv("PSEUDO_SALT", "changez-moi")
N_BUSES = int(os.getenv("N_BUSES", "100"))


def connect_db():
    return psycopg2.connect(os.getenv("PG_DSN", "host=postgres dbname=buscare user=buscare password=buscare"))


def seed_reference(db):
    with db, db.cursor() as cur:
        for i in range(N_BUSES):
            cur.execute("INSERT INTO bus(bus_id, modele) VALUES (%s,%s) ON CONFLICT DO NOTHING",
                        (model.bus_id(i), model.model_of(i)))


def save_failures(db, start, end):
    with db, db.cursor() as cur:
        for i in range(N_BUSES):
            for f in model.failure_records(i, start, end):
                cur.execute("""INSERT INTO pannes(panne_id,bus_id,debut,composant,gravite)
                               VALUES (%(panne_id)s,%(bus_id)s,%(debut)s,%(composant)s,%(gravite)s)
                               ON CONFLICT DO NOTHING""", f)
                cur.execute("""INSERT INTO ordres_travail(ordre_id,panne_id,bus_id,type,ouvert_le,cloture_le,cout,technicien)
                               VALUES ('OT-'||%(panne_id)s,%(panne_id)s,%(bus_id)s,'correctif',%(debut)s,%(cloture)s,%(cout)s,%(technicien)s)
                               ON CONFLICT DO NOTHING""", f)


def send(producer, ts, rng):
    sent = 0
    for i in range(N_BUSES):
        msg = model.reading(i, ts, SALT)
        if msg is None:
            continue
        producer.send(TOPIC, key=msg["bus_id"], value=msg)
        sent += 1
        if rng.random() < 0.005:       # doublon
            producer.send(TOPIC, key=msg["bus_id"], value=msg)
        if rng.random() < 0.005:       # message invalide
            producer.send(TOPIC, key="bad", value=model.corrupt(msg, rng))
    return sent


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("mode", choices=["backfill", "live"])
    ap.add_argument("--days", type=int, default=30)
    ap.add_argument("--step", type=int, default=600, help="secondes entre deux mesures (backfill)")
    ap.add_argument("--interval", type=int, default=5, help="secondes entre deux mesures (live)")
    args = ap.parse_args()

    producer = KafkaProducer(
        bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP", "kafka:9092"),
        key_serializer=lambda k: k.encode(),
        value_serializer=lambda v: json.dumps(v).encode(),
        linger_ms=50, acks="all")
    db = connect_db()
    seed_reference(db)
    rng = random.Random(7)
    now = datetime.now(timezone.utc).replace(microsecond=0)

    if args.mode == "backfill":
        ts = (now - timedelta(days=args.days)).replace(minute=0, second=0)
        save_failures(db, ts, now)
        total = 0
        while ts < now:
            total += send(producer, ts, rng)
            ts += timedelta(seconds=args.step)
        producer.flush()
        print(f"backfill terminé : {total} messages")
    else:
        started = now - timedelta(days=1)
        while True:
            tick = datetime.now(timezone.utc).replace(microsecond=0)
            send(producer, tick, rng)
            save_failures(db, started, tick)
            producer.flush()
            time.sleep(args.interval)


if __name__ == "__main__":
    main()
