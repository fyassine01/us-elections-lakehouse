"""Score a simulation run with the registered model -> gold/state_predictions.

    docker compose run --rm spark python jobs/predict_live.py                    # latest run
    docker compose run --rm spark python jobs/predict_live.py --run-id swing2020
    docker compose run --rm spark python jobs/predict_live.py --model-uri models:/state_flip_classifier/3

Grain: run x state x snapshot (the guide's gold/state_predictions).

flip_probability is the model's PRE-ELECTION risk (features from previous
elections only), loaded from the MLflow registry (alias "current"). It does not
change during the night: the model never saw live counts, because there is no
history of live counts to learn from. Each snapshot puts that risk next to
what the live count shows right now (leader, margin, counties reporting), so
the dashboard can say "the model gave PA a 41 % flip risk; the live count now
has the other party ahead".
"""
import argparse
import datetime as dt
import os
import sys

os.environ.setdefault("GIT_PYTHON_REFRESH", "quiet")

import mlflow  # noqa: E402
import mlflow.spark  # noqa: E402
from mlflow.tracking import MlflowClient  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from lakehouse import ml  # noqa: E402
from lakehouse.dq import update_freshness  # noqa: E402
from lakehouse.gold import check_run_id, latest_live_run, read_run, register_gold, replace_run  # noqa: E402
from lakehouse.session import create_spark  # noqa: E402
from lakehouse.tracking import MODEL_ALIAS, MODEL_NAME, tracking_uri, wait_for_mlflow  # noqa: E402


def resolve_model(client: MlflowClient, model_uri: str | None) -> tuple[str, str, str, float]:
    """(uri, version, mlflow_run_id, threshold) of the model to use."""
    if model_uri and not model_uri.startswith(f"models:/{MODEL_NAME}"):
        return model_uri, "unregistered", "", 0.5
    if model_uri and "@" not in model_uri:
        version = model_uri.rstrip("/").split("/")[-1]
        mv = client.get_model_version(MODEL_NAME, version)
    else:
        mv = client.get_model_version_by_alias(MODEL_NAME, MODEL_ALIAS)
    threshold = float(client.get_run(mv.run_id).data.params.get("threshold", 0.5))
    return f"models:/{MODEL_NAME}/{mv.version}", str(mv.version), mv.run_id, threshold


def main() -> int:
    p = argparse.ArgumentParser()
    p.add_argument("--run-id", default=None, help="simulation run (default: latest in Silver)")
    p.add_argument("--model-uri", default=None, help=f"default: models:/{MODEL_NAME}@{MODEL_ALIAS}")
    args = p.parse_args()

    wait_for_mlflow()
    mlflow.set_tracking_uri(tracking_uri())
    client = MlflowClient()
    try:
        uri, version, model_run_id, threshold = resolve_model(client, args.model_uri)
    except Exception as exc:  # noqa: BLE001 - mlflow RestException when nothing is registered
        print(f"[predict] no registered model ({exc}): run 'make train' first.")
        return 1

    spark = create_spark("predict-live")
    run_id = args.run_id or latest_live_run(spark)
    missing = register_gold(spark, ["ml_features", "state_live"])
    if not run_id or missing:
        print(f"[predict] nothing to score: run={run_id}, missing Gold tables={missing} "
              "(make train, then make gold-live).")
        return 1
    run_id = check_run_id(run_id)
    live = read_run(spark, "state_live", run_id)
    year = live.agg(F.max("election_year")).first()[0]
    if year is None:
        print(f"[predict] run {run_id} has no rows in gold/state_live (make gold-live run={run_id}).")
        return 1

    # pre-election features of the run's election (they only use elections < year)
    features = spark.table("gold_ml_features").filter((F.col("election_year") == year) & F.col("features_complete"))
    model = mlflow.spark.load_model(uri, dfs_tmpdir="/tmp/mlflow_dfs")
    prior = (ml.with_probability(model.transform(features), threshold)
               .select("state_po", "prev_winner_party", "flip_probability", "predicted_flip"))

    scored_at = dt.datetime.now(dt.timezone.utc).replace(tzinfo=None)
    pred = (live.join(prior, "state_po", "left")
                .withColumn("leader_differs_from_prev_winner",
                            F.col("leader").isNotNull() & (F.col("leader") != F.col("prev_winner_party")))
                .withColumn("live_signal",
                            F.when(F.col("leader").isNull(), "not reporting")
                             .when(F.col("leader_differs_from_prev_winner"), "other party leading")
                             .otherwise("previous winner leading"))
                .select("run_id", "election_year", "snapshot_ts", "state_po", "flip_probability",
                        "predicted_flip", "prev_winner_party", F.col("leader").alias("live_leader"),
                        F.col("margin_pct").alias("live_margin_pct"), "counties_reporting_pct",
                        "pct_reporting", "leader_differs_from_prev_winner", "live_signal",
                        "is_final_snapshot",
                        F.lit(scored_at).alias("scored_at"), F.lit(MODEL_NAME).alias("model_name"),
                        F.lit(version).alias("model_version"), F.lit(model_run_id).alias("mlflow_run_id"),
                        F.lit(threshold).alias("threshold"), F.lit(True).alias("is_experimental")))
    replace_run(spark, pred, "state_predictions", run_id)

    out = read_run(spark, "state_predictions", run_id)
    rows = out.count()
    unscored = out.filter(F.col("flip_probability").isNull()).select("state_po").distinct().count()
    update_freshness("gold.state_predictions", rows)
    print(f"[predict] run {run_id}: {rows:,} state x snapshot rows, model {MODEL_NAME} v{version}"
          + (f", {unscored} state(s) without complete features" if unscored else ""))
    (out.filter("is_final_snapshot")
        .select("state_po", F.round("flip_probability", 3).alias("p_flip"), "predicted_flip",
                "prev_winner_party", "live_leader", "live_signal")
        .orderBy(F.desc("p_flip")).show(60, truncate=False))
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
