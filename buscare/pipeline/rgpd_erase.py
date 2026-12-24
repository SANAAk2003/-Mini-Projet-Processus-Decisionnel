"""Droit à l'effacement d'un conducteur. Arrêter d'abord le service `stream`.

  python -m pipeline.rgpd_erase DRV-00042
Kafka : les messages expirent avec la rétention (30 jours).
"""
import os
import sys

from delta.tables import DeltaTable
from pyspark.sql import functions as F

from pipeline import config
from simulator.model import pseudonym


def main(driver_id):
    pseudo = pseudonym(driver_id, os.getenv("PSEUDO_SALT", "changez-moi"))
    spark = config.spark_session("rgpd-erase")
    spark.conf.set("spark.databricks.delta.retentionDurationCheck.enabled", "false")
    targets = {"silver/telemetry": F.col("driver_pseudo") == pseudo,
               "silver/quarantine": F.col("raw").contains(pseudo),
               "bronze/events": F.col("value").contains(pseudo)}
    for name, condition in targets.items():
        table = DeltaTable.forPath(spark, config.path(name))
        table.delete(condition)
        table.vacuum(0)          # supprime physiquement les anciens fichiers
        print("effacé :", name)


if __name__ == "__main__":
    main(sys.argv[1])
