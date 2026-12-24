"""Chemin unique Kappa : Kafka -> Bronze -> Silver -> Gold.

  python -m pipeline.stream          # en continu (démonstration temps réel)
  python -m pipeline.stream --once   # traite tout ce qui est disponible puis s'arrête
Rejeu : PIPELINE_VERSION=v2 WINDOW_SHORT_H=3 python -m pipeline.stream --once
"""
import argparse
from datetime import datetime, timedelta, timezone

from delta.tables import DeltaTable
from pyspark.ml import PipelineModel
from pyspark.sql import Window
from pyspark.sql import functions as F

from ml import core
from pipeline import config, quality
from pipeline import transforms as T

TOPICS = "bus.telemetry,cdc.public.pannes,cdc.public.ordres_travail"
SERVING = config.VERSION == config.SERVING_VERSION

SCHEMAS = {
    "bronze/events": "topic string, partition int, offset long, kafka_ts timestamp, value string, "
                     "ingest_ts timestamp, source string, day date",
    "silver/telemetry": "msg_id string, bus_id string, ts timestamp, driver_pseudo string, lat double, "
                        "lon double, tp2 double, tp3 double, reservoirs double, oil_temp double, "
                        "motor_current double, ingest_ts timestamp, day date",
    "silver/pannes": "panne_id string, bus_id string, debut timestamp, composant string, gravite string",
    "silver/ordres": "ordre_id string, panne_id string, bus_id string, type string, ouvert_le timestamp, "
                     "cloture_le timestamp, cout double",
    "silver/quarantine": "msg_id string, bus_id string, ts timestamp, driver_pseudo string, lat double, "
                         "lon double, tp2 double, tp3 double, reservoirs double, oil_temp double, "
                         "motor_current double, raw string, ingest_ts timestamp, reason string",
    "silver/quality": "regle string, colonne string, succes boolean, nb_invalides long, controle_le timestamp",
    "gold/live": "bus_id string, ts timestamp, lat double, lon double, tp3 double, oil_temp double, "
                 "motor_current double",
    "gold/alerts": "bus_id string, hour timestamp, probability double, created_at timestamp",
}
_model = None


def ensure_tables(spark):
    for name, schema in SCHEMAS.items():
        target = config.path(name)
        if not DeltaTable.isDeltaTable(spark, target):
            writer = spark.createDataFrame([], schema).write.format("delta")
            if name in ("bronze/events", "silver/telemetry"):
                writer = writer.partitionBy("day")
            writer.save(target)


def table(spark, name):
    return DeltaTable.forPath(spark, config.path(name))


def read(spark, name):
    return spark.read.format("delta").load(config.path(name))


def upsert(spark, df, name, keys):
    """MERGE idempotent ; crée la table au premier passage (schéma issu des données)."""
    if not DeltaTable.isDeltaTable(spark, config.path(name)):
        df.write.format("delta").save(config.path(name))
        return
    cond = " AND ".join(f"t.{k} = s.{k}" for k in keys)
    (table(spark, name).alias("t").merge(df.alias("s"), cond)
     .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute())


def cdc(spark, batch, topic, name, key, timestamps):
    rows = batch.filter(F.col("topic") == topic)
    if rows.isEmpty():
        return
    schema = read(spark, name).schema
    fields = ", ".join(f"{f.name} {'string' if f.name in timestamps else f.dataType.simpleString()}" for f in schema)
    latest = Window.partitionBy(f"j.{key}").orderBy(F.col("kafka_ts").desc(), F.col("offset").desc())
    out = (rows.withColumn("j", F.from_json("value", fields))
           .withColumn("_rank", F.row_number().over(latest)).filter("_rank = 1").select("j.*"))
    for c in timestamps:
        out = out.withColumn(c, F.to_timestamp(c))
    upsert(spark, out.filter(F.col(key).isNotNull()), name, [key])


def to_silver(batch, batch_id):
    spark = batch.sparkSession
    batch.persist()
    telemetry = batch.filter("topic = 'bus.telemetry'")
    if not telemetry.isEmpty():
        parsed = T.parse_telemetry(telemetry)
        _, rows = quality.validate(parsed)            # rapport Great Expectations du lot
        now = datetime.now(timezone.utc)
        spark.createDataFrame([(r["regle"], r["colonne"], r["succes"], r["nb_invalides"], now) for r in rows],
                              SCHEMAS["silver/quality"]).write.format("delta").mode("append") \
             .save(config.path("silver/quality"))
        valid, rejected = T.split_quality(parsed)
        rejected.write.format("delta").mode("append").save(config.path("silver/quarantine"))
        valid = valid.withColumn("day", F.to_date("ts"))
        (table(spark, "silver/telemetry").alias("t")
         .merge(valid.alias("s"), "t.day = s.day AND t.msg_id = s.msg_id")
         .whenNotMatchedInsertAll().execute())
    cdc(spark, batch, "cdc.public.pannes", "silver/pannes", "panne_id", ["debut"])
    cdc(spark, batch, "cdc.public.ordres_travail", "silver/ordres", "ordre_id", ["ouvert_le", "cloture_le"])
    batch.unpersist()


def load_model(spark):
    global _model
    if _model is None:
        try:
            meta = spark.read.json(config.MODEL_PATH + "_meta").first()
            _model = (PipelineModel.load(config.MODEL_PATH), float(meta["threshold"]))
        except Exception as exc:                        # pas encore entraîné
            print("scoring désactivé :", type(exc).__name__)
    return _model


def to_gold(batch, batch_id):
    if batch.isEmpty():
        return
    spark = batch.sparkSession
    batch.persist()
    buses = batch.select("bus_id").distinct()
    first_hour = batch.agg(F.min(F.date_trunc("hour", "ts"))).first()[0]

    silver = read(spark, "silver/telemetry").filter(F.col("ts") >= F.lit(first_hour)).join(buses, "bus_id")
    upsert(spark, T.hourly(silver), "gold/hourly", ["bus_id", "hour"])

    history = read(spark, "gold/hourly").filter(
        F.col("hour") >= F.lit(first_hour - timedelta(hours=config.LONG_H))).join(buses, "bus_id")
    feats = T.features(history).filter(F.col("hour") >= F.lit(first_hour))
    upsert(spark, feats, "gold/features", ["bus_id", "hour"])

    newest = Window.partitionBy("bus_id").orderBy(F.col("ts").desc())
    live = (batch.withColumn("_r", F.row_number().over(newest)).filter("_r = 1")
            .select("bus_id", "ts", "lat", "lon", "tp3", "oil_temp", "motor_current"))
    (table(spark, "gold/live").alias("t").merge(live.alias("s"), "t.bus_id = s.bus_id")
     .whenMatchedUpdateAll("s.ts > t.ts").whenNotMatchedInsertAll().execute())

    loaded = load_model(spark)
    if loaded:
        model, threshold = loaded
        last = Window.partitionBy("bus_id").orderBy(F.col("hour").desc())
        current = (read(spark, "gold/features").join(buses, "bus_id")
                   .withColumn("_r", F.row_number().over(last)).filter("_r = 1").drop("_r"))
        alerts = (core.score(model, current).filter(F.col("p") >= threshold)
                  .select("bus_id", "hour", F.col("p").alias("probability"),
                          F.current_timestamp().alias("created_at")))
        upsert(spark, alerts, "gold/alerts", ["bus_id", "hour"])

    if SERVING:
        config.to_postgres(read(spark, "gold/live"), "gold.live_status")
        config.to_postgres(read(spark, "gold/alerts"), "gold.alerts")
        (batch.agg(F.current_timestamp().alias("at"), F.count("*").alias("messages"),
                   F.countDistinct("bus_id").alias("bus_actifs"), F.avg("tp3").alias("tp3_moyen"),
                   F.avg("oil_temp").alias("temp_huile_moyenne"))
         .write.jdbc(config.PG_URL, "gold.flux", mode="append", properties=config.PG_PROPS))
        config.to_postgres(spark.range(1).select(F.current_timestamp().alias("at")), "gold.heartbeat")
    batch.unpersist()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--once", action="store_true")
    args = ap.parse_args()
    spark = config.spark_session(f"buscare-stream-{config.VERSION}")
    spark.sparkContext.setLogLevel("WARN")
    ensure_tables(spark)

    def start(writer, name):
        writer = writer.option("checkpointLocation", config.path("checkpoints", name)).queryName(name)
        writer = writer.trigger(availableNow=True) if args.once else writer.trigger(processingTime="10 seconds")
        query = writer.start()
        if args.once:
            query.awaitTermination()

    kafka = (spark.readStream.format("kafka").option("kafka.bootstrap.servers", config.KAFKA)
             .option("subscribe", TOPICS).option("startingOffsets", "earliest")
             .option("maxOffsetsPerTrigger", 100000).option("failOnDataLoss", "false").load())
    bronze = kafka.select(
        "topic", "partition", "offset", F.col("timestamp").alias("kafka_ts"),
        F.col("value").cast("string").alias("value"), F.current_timestamp().alias("ingest_ts"),
        F.when(F.col("topic").startswith("cdc."), "cdc-postgres").otherwise("simulateur").alias("source"),
        F.to_date("timestamp").alias("day"))
    start(bronze.writeStream.format("delta").partitionBy("day").outputMode("append")
          .option("path", config.path("bronze/events")), "bronze")

    def stream_of(name):
        return (spark.readStream.format("delta").option("skipChangeCommits", "true")
                .option("maxFilesPerTrigger", 20).load(config.path(name)))

    start(stream_of("bronze/events").writeStream.foreachBatch(to_silver), "silver")
    start(stream_of("silver/telemetry").writeStream.foreachBatch(to_gold), "gold")
    if not args.once:
        spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
