"""Spark MLlib building blocks of the flip model (chunk 8).

Kept free of I/O and of MLflow so the unit tests can train on 20 rows.

    question : does the state's winning party change vs the previous election?
    label    : gold/ml_features.label (1 = flipped)
    split    : BY YEAR (train 2008-2016, test 2020), never a random split of rows
    models   : RandomForestClassifier (reference) vs GBTClassifier (comparison)
"""
from __future__ import annotations

from dataclasses import dataclass, field

from pyspark.ml import Pipeline
from pyspark.ml.classification import GBTClassifier, RandomForestClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator, MulticlassClassificationEvaluator
from pyspark.ml.feature import OneHotEncoder, StringIndexer, VectorAssembler
from pyspark.ml.functions import vector_to_array
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

# Features: every one is computed from elections BEFORE the target year.
NUMERIC_FEATURES = [
    "prev_margin_pct", "prev2_margin_pct", "margin_trend", "abs_prev_margin",
    "prev_two_party_margin_pct", "prev_other_share_pct", "prev_turnout_growth",
    "prev_winner_dem", "log_population", "income_k", "bachelor_rate",
]
CATEGORICAL_FEATURES = ["census_region"]

# Columns that describe the TARGET election itself: never allowed as a feature.
FORBIDDEN_FEATURES = {
    "label", "flipped", "actual_winner_party", "winner_party", "margin_pct", "two_party_margin_pct",
    "dem_votes", "rep_votes", "other_votes", "total_votes", "dem_share_pct", "rep_share_pct",
    "other_share_pct", "swing_pts", "votes_in_counties", "votes_outside_counties",
}
assert not FORBIDDEN_FEATURES & set(NUMERIC_FEATURES + CATEGORICAL_FEATURES)

LABEL, WEIGHT = "label", "class_weight"


@dataclass
class Candidate:
    """One model configuration compared during validation."""
    name: str
    family: str                      # random_forest | gbt
    params: dict = field(default_factory=dict)


CANDIDATES = [
    Candidate("rf_depth3", "random_forest", {"numTrees": 300, "maxDepth": 3, "minInstancesPerNode": 2}),
    Candidate("rf_depth5", "random_forest", {"numTrees": 300, "maxDepth": 5, "minInstancesPerNode": 2}),
    Candidate("gbt_depth2", "gbt", {"maxIter": 40, "maxDepth": 2, "stepSize": 0.1}),
    Candidate("gbt_depth3", "gbt", {"maxIter": 40, "maxDepth": 3, "stepSize": 0.1}),
]
SEED = 42


def build_pipeline(candidate: Candidate) -> Pipeline:
    indexer = StringIndexer(inputCol="census_region", outputCol="region_idx", handleInvalid="keep")
    encoder = OneHotEncoder(inputCols=["region_idx"], outputCols=["region_vec"], handleInvalid="keep")
    assembler = VectorAssembler(inputCols=NUMERIC_FEATURES + ["region_vec"], outputCol="features",
                                handleInvalid="error")   # NULL features are filtered BEFORE (features_complete)
    if candidate.family == "random_forest":
        model = RandomForestClassifier(labelCol=LABEL, featuresCol="features", weightCol=WEIGHT,
                                       seed=SEED, featureSubsetStrategy="sqrt", **candidate.params)
    elif candidate.family == "gbt":
        model = GBTClassifier(labelCol=LABEL, featuresCol="features", weightCol=WEIGHT,
                              seed=SEED, **candidate.params)
    else:
        raise ValueError(f"unknown model family {candidate.family}")
    return Pipeline(stages=[indexer, encoder, assembler, model])


def add_class_weights(train: DataFrame, data: DataFrame | None = None) -> DataFrame:
    """Balanced weights computed on the TRAINING rows only: few states flip,
    so without weights a model can score 90 % accuracy by never predicting a flip."""
    counts = {r[LABEL]: r["n"] for r in train.groupBy(LABEL).agg(F.count("*").alias("n")).collect()}
    n, pos = sum(counts.values()), counts.get(1, 0)
    neg = n - pos
    w_pos = n / (2.0 * pos) if pos else 1.0
    w_neg = n / (2.0 * neg) if neg else 1.0
    target = train if data is None else data
    return target.withColumn(WEIGHT, F.when(F.col(LABEL) == 1, F.lit(w_pos)).otherwise(F.lit(w_neg)))


def rolling_folds(train_years: list[int]) -> list[tuple[list[int], int]]:
    """Time-ordered validation: fit on the years before V, validate on V.
    [2008, 2012, 2016] -> [([2008], 2012), ([2008, 2012], 2016)]"""
    years = sorted(train_years)
    return [(years[:i], years[i]) for i in range(1, len(years))]


def tune_threshold(pairs: list[tuple[float, int]], default: float = 0.5) -> tuple[float, dict]:
    """Decision threshold that maximises F1(flip) on VALIDATION predictions.

    pairs = (p(flip), true label) collected on the rolling validation folds, i.e.
    on the training years only: the test year never influences the threshold.
    Flips are rare (~5 of 51 states), so the 0.5 default of a balanced problem
    can end up predicting no flip at all. Ties keep the HIGHER threshold (fewer
    false alarms). No positive in the validation years -> `default`.
    """
    positives = sum(1 for _, y in pairs if y == 1)
    if not pairs or positives == 0:
        return default, {"method": "default (no flip in the validation years)", "f1": float("nan")}
    candidates = sorted({round(p, 4) for p, _ in pairs} | {round(0.05 * i, 2) for i in range(1, 20)})
    best_t, best = default, (-1.0, 0, 0, 0)
    for t in candidates:
        tp = sum(1 for p, y in pairs if p >= t and y == 1)
        fp = sum(1 for p, y in pairs if p >= t and y == 0)
        fn = positives - tp
        f1 = 2 * tp / (2 * tp + fp + fn) if tp else 0.0
        if f1 >= best[0]:               # ">=" + ascending order: a tie keeps the higher threshold
            best_t, best = t, (f1, tp, fp, fn)
    f1, tp, fp, fn = best
    return float(best_t), {"method": "max F1 on validation folds", "f1": f1, "tp": tp, "fp": fp, "fn": fn,
                           "validation_rows": len(pairs), "validation_flips": positives}


def with_probability(pred: DataFrame, threshold: float) -> DataFrame:
    """p(flip) as a plain double, and the decision at the chosen threshold."""
    return (pred.withColumn("flip_probability", vector_to_array("probability").getItem(1))
                .withColumn("predicted_flip", (F.col("flip_probability") >= threshold).cast("int")))


def evaluate(pred: DataFrame) -> dict:
    """Unweighted metrics of a prediction DataFrame (label, rawPrediction, predicted_flip)."""
    labels = {r[LABEL] for r in pred.select(LABEL).distinct().collect()}
    scored = pred.withColumn("prediction_at_threshold", F.col("predicted_flip").cast("double"))
    multi = MulticlassClassificationEvaluator(labelCol=LABEL, predictionCol="prediction_at_threshold")
    out = {
        "rows": pred.count(),
        "positives": pred.filter(F.col(LABEL) == 1).count(),
        "accuracy": multi.evaluate(scored, {multi.metricName: "accuracy"}),
        "f1_weighted": multi.evaluate(scored, {multi.metricName: "f1"}),
        "f1_flip": multi.evaluate(scored, {multi.metricName: "fMeasureByLabel", multi.metricLabel: 1.0}),
        "precision_flip": multi.evaluate(scored, {multi.metricName: "precisionByLabel", multi.metricLabel: 1.0}),
        "recall_flip": multi.evaluate(scored, {multi.metricName: "recallByLabel", multi.metricLabel: 1.0}),
    }
    if labels == {0, 1}:   # AUC is undefined when the year has a single class
        binary = BinaryClassificationEvaluator(labelCol=LABEL, rawPredictionCol="rawPrediction")
        out["auc"] = binary.evaluate(pred, {binary.metricName: "areaUnderROC"})
        out["auc_pr"] = binary.evaluate(pred, {binary.metricName: "areaUnderPR"})
    cm = pred.groupBy(LABEL, "predicted_flip").count().collect()
    out["confusion"] = {f"label{r[LABEL]}_pred{r['predicted_flip']}": r["count"] for r in cm}
    return out


def baselines(test: DataFrame, close_margin: float = 5.0) -> dict:
    """Two naive rules the model must beat to be worth anything."""
    def score(df: DataFrame) -> dict:
        tp = df.filter((F.col(LABEL) == 1) & (F.col("predicted_flip") == 1)).count()
        fp = df.filter((F.col(LABEL) == 0) & (F.col("predicted_flip") == 1)).count()
        fn = df.filter((F.col(LABEL) == 1) & (F.col("predicted_flip") == 0)).count()
        n = df.count()
        acc = df.filter(F.col(LABEL) == F.col("predicted_flip")).count() / n if n else 0.0
        f1 = 2 * tp / (2 * tp + fp + fn) if (2 * tp + fp + fn) else 0.0
        return {"accuracy": acc, "f1_flip": f1}
    return {
        "never_flip": score(test.withColumn("predicted_flip", F.lit(0))),
        f"close_prev_margin_lt_{close_margin:g}": score(
            test.withColumn("predicted_flip", (F.abs("prev_margin_pct") < close_margin).cast("int"))),
    }


def feature_importances(model, transformed: DataFrame) -> list[tuple[str, float]]:
    """Names from the assembled vector's metadata (one-hot columns included), sorted."""
    attrs = transformed.schema["features"].metadata.get("ml_attr", {}).get("attrs", {})
    names = {a["idx"]: a["name"] for group in attrs.values() for a in group}
    values = model.stages[-1].featureImportances.toArray()
    return sorted(((names.get(i, f"f{i}"), float(v)) for i, v in enumerate(values)), key=lambda x: -x[1])
