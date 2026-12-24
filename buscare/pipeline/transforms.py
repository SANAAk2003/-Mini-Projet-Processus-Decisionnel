"""Logique métier : des fonctions DataFrame -> DataFrame, sans entrées/sorties.

Un seul code pour le flux et le rejeu (architecture Kappa). Testé par tests/.
"""
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

from pipeline import config

NUMERIC = ["lat", "lon", "tp2", "tp3", "reservoirs", "oil_temp", "motor_current"]
TELEMETRY_SCHEMA = StructType(
    [StructField(c, StringType()) for c in ["msg_id", "bus_id", "ts", "driver_pseudo"]]
    + [StructField(c, DoubleType()) for c in NUMERIC])

# Règles de qualité : définies une fois, utilisées par la quarantaine ET Great Expectations
RANGES = {"tp2": (-0.5, 12.0), "tp3": (0.0, 12.0), "reservoirs": (0.0, 12.0),
          "oil_temp": (-10.0, 130.0), "motor_current": (0.0, 12.0),
          "lat": (33.0, 34.0), "lon": (-8.5, -7.0)}
REQUIRED = ["msg_id", "bus_id", "ts"]


def parse_telemetry(bronze: DataFrame) -> DataFrame:
    """bronze : colonnes value (JSON texte) et ingest_ts."""
    return (bronze.select(F.from_json("value", TELEMETRY_SCHEMA).alias("j"), "value", "ingest_ts")
            .select("j.*", F.col("value").alias("raw"), "ingest_ts")
            .withColumn("ts", F.to_timestamp("ts")))


def split_quality(df: DataFrame):
    """Retourne (valides, quarantaine avec la raison)."""
    checks = [F.when(F.col(c).isNull(), F.lit(f"{c} manquant")) for c in REQUIRED]
    checks += [F.when(F.col(c).isNull() | ~F.col(c).between(lo, hi), F.lit(f"{c} hors plage"))
               for c, (lo, hi) in RANGES.items()]
    flagged = df.withColumn("reason", F.concat_ws("; ", *checks))
    valid = flagged.filter(F.col("reason") == "").drop("reason", "raw")
    return valid.dropDuplicates(["msg_id"]), flagged.filter(F.col("reason") != "")


def hourly(silver: DataFrame) -> DataFrame:
    loaded = F.col("motor_current") > 5.5
    return (silver.groupBy("bus_id", F.date_trunc("hour", "ts").alias("hour"))
            .agg(F.count("*").alias("n"),
                 F.avg("tp3").alias("tp3_mean"), F.stddev_pop("tp3").alias("tp3_std"),
                 F.avg("oil_temp").alias("oil_mean"), F.max("oil_temp").alias("oil_max"),
                 F.avg("motor_current").alias("current_mean"),
                 F.avg(loaded.cast("double")).alias("duty"),
                 F.coalesce(F.avg(F.when(loaded, F.col("tp2"))), F.lit(0.0)).alias("tp2_load")))


METRICS = ["tp3_mean", "tp3_std", "oil_mean", "duty", "tp2_load"]


def features(hourly_df: DataFrame, short_h: int = config.SHORT_H, long_h: int = config.LONG_H) -> DataFrame:
    """Moyennes glissantes courtes et longues + tendance (courte - longue). Passé uniquement."""
    df = hourly_df.withColumn("_t", F.col("hour").cast("long"))

    def window(hours):
        return Window.partitionBy("bus_id").orderBy("_t").rangeBetween(-(hours - 1) * 3600, 0)

    cols = []
    for m in METRICS:
        short, long = F.avg(m).over(window(short_h)), F.avg(m).over(window(long_h))
        cols += [short.alias(f"{m}_s"), long.alias(f"{m}_l"), (short - long).alias(f"{m}_trend")]
    cols += [F.stddev_pop("tp3_mean").over(window(long_h)).alias("tp3_var_l"),
             F.max("oil_max").over(window(short_h)).alias("oil_max_s")]
    return df.select(*hourly_df.columns, *cols)


FEATURE_COLS = [f"{m}_{k}" for m in METRICS for k in ("s", "l", "trend")] + ["tp3_var_l", "oil_max_s"]


def label(feats: DataFrame, pannes: DataFrame, horizon_h: int = config.HORIZON_H) -> DataFrame:
    """label=1 si une panne du bus commence dans les `horizon_h` heures après la fin de l'heure.

    Les heures pendant lesquelles la panne a commencé sont exclues, ainsi que les
    dernières heures sans panne connue (leur futur n'est pas encore observé).
    """
    end = F.col("hour").cast("long") + 3600
    nxt = (feats.select("bus_id", "hour").join(pannes.select("bus_id", "debut"), "bus_id")
           .filter(F.col("debut").cast("long") >= F.col("hour").cast("long"))
           .groupBy("bus_id", "hour").agg(F.min("debut").alias("next_failure")))
    out = feats.join(nxt, ["bus_id", "hour"], "left")
    last = feats.agg(F.max("hour").cast("long")).first()[0]
    delta = F.col("next_failure").cast("long") - end
    positive = F.col("next_failure").isNotNull() & (delta <= horizon_h * 3600)
    return (out.withColumn("label", F.when(positive, 1).otherwise(0))
            .filter(F.col("next_failure").isNull() | (delta >= 0))
            .filter((F.col("label") == 1) | (end <= last - horizon_h * 3600)))


def cube(spark, hourly_df: DataFrame, buses: DataFrame, pannes: DataFrame) -> DataFrame:
    """Cube analytique Spark SQL : modèle x jour, avec tous les sous-totaux (NULL = total)."""
    hourly_df.createOrReplaceTempView("h")
    buses.createOrReplaceTempView("b")
    pannes.createOrReplaceTempView("p")
    return spark.sql("""
      WITH faits AS (
        SELECT b.modele, CAST(h.hour AS DATE) AS jour, 1 AS bus_heure, h.tp3_mean, h.oil_mean, 0 AS panne
        FROM h JOIN b USING (bus_id)
        UNION ALL
        SELECT b.modele, CAST(p.debut AS DATE), 0, NULL, NULL, 1
        FROM p JOIN b USING (bus_id))
      SELECT modele, jour, SUM(bus_heure) AS bus_heures, AVG(tp3_mean) AS tp3_moyen,
             AVG(oil_mean) AS temp_huile_moyenne, SUM(panne) AS pannes
      FROM faits GROUP BY CUBE(modele, jour)""")


def kpis(hourly_df: DataFrame, ordres: DataFrame, n_buses: int) -> DataFrame:
    """Indicateurs journaliers. Disponibilité = 1 - heures d'atelier / heures de flotte."""
    days = hourly_df.select(F.to_date("hour").alias("jour")).distinct()
    o = (ordres.withColumn("jour", F.to_date("ouvert_le"))
         .groupBy("jour").agg(
             F.count("*").alias("pannes"),
             F.sum((F.col("cloture_le").cast("long") - F.col("ouvert_le").cast("long")) / 3600).alias("h_atelier"),
             F.sum("cout").alias("cout_correctif")))
    return (days.join(o, "jour", "left").fillna(0)
            .withColumn("disponibilite", 1 - F.col("h_atelier") / F.lit(n_buses * 24.0))
            .withColumn("mtbf_jours", F.when(F.col("pannes") > 0, F.lit(float(n_buses)) / F.col("pannes")))
            .select("jour", "disponibilite", "pannes", "mtbf_jours", "cout_correctif").orderBy("jour"))
