"""Test complémentaire sur les données réelles MetroPT-3 (4 pannes documentées seulement).

  python -m ml.metropt_eval data/MetroPT3.csv
Entraînement : jusqu'au 1er juin 2020 (2 premières pannes). Test : ensuite.
"""
import sys
from datetime import datetime, timezone

from pyspark.sql import functions as F

from ml import core
from pipeline import config
from pipeline.transforms import features, hourly, label

FAILURES = ["2020-04-18 00:00:00", "2020-05-29 23:30:00", "2020-06-05 10:00:00", "2020-07-15 14:30:00"]


def main(csv_path):
    spark = config.spark_session("metropt")
    raw = spark.read.option("header", True).option("inferSchema", True).csv(csv_path)
    data = raw.select(F.lit("METRO").alias("bus_id"), F.to_timestamp("timestamp").alias("ts"),
                      F.col("TP2").alias("tp2"), F.col("TP3").alias("tp3"),
                      F.col("Oil_temperature").alias("oil_temp"), F.col("Motor_current").alias("motor_current"))
    pannes = spark.createDataFrame([("METRO", f) for f in FAILURES], "bus_id string, d string") \
                  .select("bus_id", F.to_timestamp("d").alias("debut"))
    labeled = label(features(hourly(data)), pannes)
    cut = datetime(2020, 6, 1, tzinfo=timezone.utc).timestamp()
    train = core.add_weights(labeled.filter(F.col("hour").cast("long") < cut))
    test = labeled.filter(F.col("hour").cast("long") >= cut)
    for kind in ("random_forest", "gbt"):
        model = core.build(kind).fit(train)
        print(kind, core.evaluate(core.score(model, test), 0.5))


if __name__ == "__main__":
    main(sys.argv[1])
