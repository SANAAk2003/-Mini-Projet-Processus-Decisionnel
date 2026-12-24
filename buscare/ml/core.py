"""Entraînement et évaluation Spark MLlib (indépendants du stockage)."""
from pyspark.ml import Pipeline
from pyspark.ml.classification import GBTClassifier, RandomForestClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.functions import vector_to_array
from pyspark.sql import functions as F

from pipeline.transforms import FEATURE_COLS

GAP_S = 48 * 3600  # écart entre les périodes pour éviter la fuite d'information


def temporal_split(df):
    """Découpage chronologique 60 % / 20 % / 20 % avec 48 h de séparation."""
    df = df.withColumn("_t", F.col("hour").cast("long"))
    lo, hi = df.agg(F.min("_t"), F.max("_t")).first()
    c1, c2 = lo + 0.6 * (hi - lo), lo + 0.8 * (hi - lo)
    return (df.filter(F.col("_t") <= c1 - GAP_S),
            df.filter((F.col("_t") > c1) & (F.col("_t") <= c2 - GAP_S)),
            df.filter(F.col("_t") > c2))


def add_weights(df):
    pos = df.filter("label = 1").count()
    total = df.count()
    if pos == 0 or pos == total:
        raise ValueError("Il faut des exemples des deux classes : allongez la période simulée.")
    return df.withColumn("weight", F.when(F.col("label") == 1, total / (2 * pos)).otherwise(total / (2 * (total - pos))))


def build(kind):
    assembler = VectorAssembler(inputCols=FEATURE_COLS, outputCol="features", handleInvalid="skip")
    if kind == "random_forest":
        clf = RandomForestClassifier(labelCol="label", weightCol="weight", numTrees=60, maxDepth=7,
                                     minInstancesPerNode=20, seed=42)
    else:
        clf = GBTClassifier(labelCol="label", weightCol="weight", maxIter=30, maxDepth=4, seed=42)
    return Pipeline(stages=[assembler, clf])


def score(model, df):
    return model.transform(df).withColumn("p", vector_to_array("probability")[1])


def confusion(scored, threshold):
    pred = (F.col("p") >= threshold).cast("int")
    r = scored.agg(F.sum(pred * F.col("label")).alias("tp"), F.sum(pred * (1 - F.col("label"))).alias("fp"),
                   F.sum((1 - pred) * F.col("label")).alias("fn")).first()
    tp, fp, fn = (r["tp"] or 0), (r["fp"] or 0), (r["fn"] or 0)
    precision = tp / (tp + fp) if tp + fp else 0.0
    recall = tp / (tp + fn) if tp + fn else 0.0
    f1 = 2 * precision * recall / (precision + recall) if precision + recall else 0.0
    return {"precision": precision, "recall": recall, "f1": f1}


def best_threshold(scored):
    return max((t / 20 for t in range(2, 19)), key=lambda t: confusion(scored, t)["f1"])


def evaluate(scored, threshold):
    out = confusion(scored, threshold)
    out["auc_pr"] = BinaryClassificationEvaluator(labelCol="label", metricName="areaUnderPR").evaluate(scored)
    # par panne : détectée au moins une fois ? combien d'heures à l'avance ?
    per_failure = (scored.filter("label = 1").groupBy("bus_id", "next_failure")
                   .agg(F.max((F.col("p") >= threshold).cast("int")).alias("hit"),
                        F.min(F.when(F.col("p") >= threshold, F.col("hour"))).alias("first")))
    r = per_failure.agg(
        F.avg("hit").alias("detected"),
        F.avg((F.col("next_failure").cast("long") - F.col("first").cast("long")) / 3600).alias("lead"),
        F.count("*").alias("n")).first()
    out.update(failures_detected=r["detected"] or 0.0, lead_time_h=r["lead"] or 0.0, test_failures=r["n"])
    return out


def train_all(labeled):
    """Entraîne RF et GBT, choisit sur la validation, évalue sur le test."""
    train, valid, test = (d.cache() for d in temporal_split(labeled))
    train = add_weights(train).cache()
    results = {}
    for kind in ("random_forest", "gbt"):
        model = build(kind).fit(train)
        scored_valid = score(model, valid)
        threshold = best_threshold(scored_valid)
        results[kind] = {"model": model, "threshold": threshold,
                         "valid_f1": confusion(scored_valid, threshold)["f1"],
                         "test": evaluate(score(model, test), threshold)}
    best = max(results, key=lambda k: results[k]["valid_f1"])
    # référence sans ML : seuil fixe sur la pression moyenne des dernières heures
    rule = lambda d: d.withColumn("p", F.when(F.col("tp3_mean_s") < 8.5, 1.0).otherwise(0.0))
    baseline = confusion(rule(test), 0.5)
    return results, best, baseline
