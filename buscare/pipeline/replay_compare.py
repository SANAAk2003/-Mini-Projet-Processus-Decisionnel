"""Démonstration du rejeu Kappa : compare les features Gold de deux versions.

  python -m pipeline.replay_compare v1 v2
"""
import sys

from pyspark.sql import functions as F

from pipeline import config


def main(a, b):
    spark = config.spark_session("replay-compare")
    load = lambda v: spark.read.format("delta").load(f"{config.LAKE}/{v}/gold/features")
    left, right = load(a), load(b)
    print(f"lignes {a} = {left.count()} | lignes {b} = {right.count()}")
    joined = left.alias("a").join(right.alias("b"), ["bus_id", "hour"])
    joined.agg(*[F.avg(F.abs(F.col(f"a.{c}") - F.col(f"b.{c}"))).alias(f"ecart_{c}")
                 for c in ("tp3_mean_s", "tp3_mean_l", "duty_trend")]).show()


if __name__ == "__main__":
    main(sys.argv[1], sys.argv[2])
