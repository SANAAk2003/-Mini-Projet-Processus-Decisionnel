"""Tâche batch : cube Spark SQL, indicateurs et bus à inspecter -> Gold + PostgreSQL."""
from pyspark.ml import PipelineModel
from pyspark.sql import Window
from pyspark.sql import functions as F

from ml import core
from pipeline import config
from pipeline import transforms as T


def main():
    spark = config.spark_session("publish")
    read = lambda name: spark.read.format("delta").load(config.path(name))
    hourly, pannes, ordres = read("gold/hourly"), read("silver/pannes"), read("silver/ordres")
    buses = spark.read.jdbc(config.PG_URL, "bus", properties=config.PG_PROPS)

    meta = spark.read.json(config.MODEL_PATH + "_meta").first()
    last = Window.partitionBy("bus_id").orderBy(F.col("hour").desc())
    current = read("gold/features").withColumn("_r", F.row_number().over(last)).filter("_r = 1").drop("_r")
    to_inspect = (core.score(PipelineModel.load(config.MODEL_PATH), current)
                  .filter(F.col("p") >= float(meta["threshold"]))
                  .select("bus_id", "hour", F.col("p").alias("probability")))

    outputs = {"cube": T.cube(spark, hourly, buses, pannes),
               "kpis": T.kpis(hourly, ordres, buses.count()),
               "to_inspect": to_inspect}
    for name, df in outputs.items():
        df.write.format("delta").mode("overwrite").option("overwriteSchema", "true") \
          .save(config.path("gold", name))
        if config.VERSION == config.SERVING_VERSION:
            config.to_postgres(df, f"gold.{name}")
        print(name, "publié")


if __name__ == "__main__":
    main()
