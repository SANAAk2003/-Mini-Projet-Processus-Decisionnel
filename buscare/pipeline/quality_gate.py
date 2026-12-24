"""Porte de qualité : échoue si la couche Silver viole une règle Great Expectations."""
import sys

from pyspark.sql import functions as F

from pipeline import config, quality


def main():
    spark = config.spark_session("quality-gate")
    silver = spark.read.format("delta").load(config.path("silver", "telemetry"))
    ok, rows = quality.validate(silver.filter(F.col("day") >= F.date_sub(F.current_date(), 7)), "silver")
    for r in rows:
        print(r)
    rejected = spark.read.format("delta").load(config.path("silver", "quarantine"))
    rejected.groupBy("reason").count().show(truncate=False)
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
