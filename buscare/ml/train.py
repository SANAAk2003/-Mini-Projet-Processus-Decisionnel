"""Tâche Airflow : features Gold -> modèles MLlib -> suivi MLflow -> modèle courant."""
import os

import mlflow

from ml import core
from pipeline import config
from pipeline.transforms import label


def main():
    spark = config.spark_session("train")
    feats = spark.read.format("delta").load(config.path("gold", "features"))
    pannes = spark.read.format("delta").load(config.path("silver", "pannes"))
    results, best, baseline = core.train_all(label(feats, pannes))

    mlflow.set_tracking_uri(os.getenv("MLFLOW_TRACKING_URI", "http://mlflow:5000"))
    mlflow.set_experiment("panne_air_48h")
    for kind, r in results.items():
        with mlflow.start_run(run_name=kind):
            mlflow.log_params({"model": kind, "threshold": r["threshold"], "version": config.VERSION,
                               "short_h": config.SHORT_H, "long_h": config.LONG_H})
            mlflow.log_metrics({f"test_{k}": float(v) for k, v in r["test"].items()})
            mlflow.log_metrics({f"baseline_{k}": v for k, v in baseline.items()})
            mlflow.set_tag("selected", kind == best)
            importances = r["model"].stages[-1].featureImportances.toArray()
            mlflow.log_dict(dict(sorted(zip(core.FEATURE_COLS, map(float, importances)),
                                        key=lambda x: -x[1])), "feature_importance.json")
        print(kind, r["test"])

    r = results[best]
    r["model"].write().overwrite().save(config.MODEL_PATH)
    spark.createDataFrame([(best, float(r["threshold"]))], "model string, threshold double") \
         .write.mode("overwrite").json(config.MODEL_PATH + "_meta")
    print("modèle retenu :", best, "| référence sans ML :", baseline)


if __name__ == "__main__":
    main()
