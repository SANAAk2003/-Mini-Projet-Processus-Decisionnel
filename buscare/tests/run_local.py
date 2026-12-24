"""Exécute toute la logique sans Kafka, Delta ni Docker (données générées en mémoire).

  python -m tests.run_local [nb_bus] [nb_jours]
"""
import json
import random
import sys
from datetime import datetime, timedelta, timezone

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from ml import core
from pipeline import quality, transforms as T
from simulator import model

START = datetime(2026, 9, 1, tzinfo=timezone.utc)


def generate(path, n_bus, days, step=600):
    rng, n = random.Random(7), 0
    end = START + timedelta(days=days)
    with open(path, "w") as f:
        ts = START
        while ts < end:
            for i in range(n_bus):
                msg = model.reading(i, ts, "test")
                if msg is None:
                    continue
                batch = [msg]
                if rng.random() < 0.005:
                    batch.append(msg)
                if rng.random() < 0.005:
                    batch.append(model.corrupt(msg, rng))
                for m in batch:
                    f.write(json.dumps(m) + "\n")
                    n += 1
            ts += timedelta(seconds=step)
    return n, end


def main(n_bus=100, days=60, out="/tmp/buscare_local"):
    import os
    os.makedirs(out, exist_ok=True)
    n, end = generate(f"{out}/raw.jsonl", n_bus, days)
    spark = (SparkSession.builder.master("local[2]").config("spark.driver.memory", "3g")
             .config("spark.sql.session.timeZone", "UTC").config("spark.sql.shuffle.partitions", "8")
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")

    bronze = spark.read.text(f"{out}/raw.jsonl").withColumn("ingest_ts", F.current_timestamp())
    parsed = T.parse_telemetry(bronze)
    ok_raw, rules_raw = quality.validate(parsed, "brut")
    valid, rejected = T.split_quality(parsed)
    valid.write.mode("overwrite").parquet(f"{out}/silver")
    silver = spark.read.parquet(f"{out}/silver")
    ok_silver, _ = quality.validate(silver, "silver")

    pannes_rows = [r for i in range(n_bus) for r in model.failure_records(i, START, end)]
    pannes = spark.createDataFrame([(r["panne_id"], r["bus_id"], r["debut"]) for r in pannes_rows],
                                   "panne_id string, bus_id string, debut timestamp")
    ordres = spark.createDataFrame([(r["debut"], r["cloture"], r["cout"]) for r in pannes_rows],
                                   "ouvert_le timestamp, cloture_le timestamp, cout double")
    buses = spark.createDataFrame([(model.bus_id(i), model.model_of(i)) for i in range(n_bus)],
                                  "bus_id string, modele string")

    T.hourly(silver).write.mode("overwrite").parquet(f"{out}/hourly")
    hourly = spark.read.parquet(f"{out}/hourly")
    T.features(hourly).write.mode("overwrite").parquet(f"{out}/features")
    feats = spark.read.parquet(f"{out}/features")
    labeled = T.label(feats, pannes).cache()
    results, best, baseline = core.train_all(labeled)

    report = {
        "messages_bruts": n, "silver": silver.count(), "quarantaine": rejected.count(),
        "ge_brut_succes": ok_raw, "ge_silver_succes": ok_silver,
        "ge_brut_regles_en_echec": [r for r in rules_raw if not r["succes"]],
        "heures_bus": hourly.count(), "pannes": pannes.count(),
        "exemples": labeled.count(), "positifs": labeled.filter("label = 1").count(),
        "modele_retenu": best,
        "test": {k: {"seuil": v["threshold"], **{m: round(float(x), 3) for m, x in v["test"].items()}}
                 for k, v in results.items()},
        "reference_sans_ml": {k: round(v, 3) for k, v in baseline.items()},
        "lignes_cube": T.cube(spark, hourly, buses, pannes).count(),
        "lignes_kpis": T.kpis(hourly, ordres, n_bus).count(),
    }
    print(json.dumps(report, indent=2, ensure_ascii=False))
    json.dump(report, open(f"{out}/report.json", "w"), indent=2, ensure_ascii=False)
    return report


if __name__ == "__main__":
    args = [int(a) for a in sys.argv[1:3]]
    main(*args)
