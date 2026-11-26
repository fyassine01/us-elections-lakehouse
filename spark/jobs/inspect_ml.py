"""Acceptance checks of the ML part: T12 (Spark MLlib) and T13 (MLflow).

    docker compose run --rm spark python jobs/inspect_ml.py [--run-id swing2020]

Exit code 1 if any check fails.
"""
import argparse
import os
import sys

os.environ.setdefault("GIT_PYTHON_REFRESH", "quiet")

import mlflow  # noqa: E402
from mlflow.tracking import MlflowClient  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from lakehouse import ml  # noqa: E402
from lakehouse.gold import check_run_id, latest_live_run, register_gold  # noqa: E402
from lakehouse.session import create_spark  # noqa: E402
from lakehouse.tracking import EXPERIMENT, MODEL_ALIAS, MODEL_NAME, tracking_uri, wait_for_mlflow  # noqa: E402

results: list[tuple[str, bool]] = []


def check(name: str, ok: bool, detail: str = "") -> None:
    results.append((name, bool(ok)))
    print(f"[{'PASS' if ok else 'FAIL'}] {name}  {detail}", flush=True)


def main() -> int:
    p = argparse.ArgumentParser()
    p.add_argument("--run-id", default=None, help="simulation run scored by predict_live (optional)")
    args = p.parse_args()

    spark = create_spark("inspect-ml")
    missing = register_gold(spark, ["ml_features", "state_history", "state_flip_scores"])
    if missing:
        print(f"missing Gold tables {missing}: run make train")
        return 1

    # ---------------------------------------------------------------- T12
    feats = spark.table("gold_ml_features")
    hist = spark.table("gold_state_history").select(
        "state_po", (F.col("election_year") + 4).alias("election_year"), F.col("margin_pct").alias("m_prev"))
    lagged_ok = (feats.join(hist, ["state_po", "election_year"])
                      .filter(F.col("prev_margin_pct") != F.col("m_prev")).count() == 0)
    dup = feats.groupBy("election_year", "state_po").count().filter("count > 1").count()
    check("T12a ml_features: one row per state x election, features = PREVIOUS election", lagged_ok and dup == 0,
          f"duplicates={dup}, prev_margin_pct equals the margin of Y-4: {lagged_ok}")
    leak = set(ml.NUMERIC_FEATURES + ml.CATEGORICAL_FEATURES) & ml.FORBIDDEN_FEATURES
    check("T12b no target-year column among the features", not leak, f"forbidden used: {sorted(leak) or 'none'}")

    scores = spark.table("gold_state_flip_scores")
    test = scores.filter(F.col("split") == "test")
    bad_p = scores.filter(~F.col("flip_probability").between(0, 1)).count()
    check("T12c model trained, every state scored with 0 <= p <= 1", test.count() >= 1 and bad_p == 0,
          f"test rows={test.count()}, bad probabilities={bad_p}")

    # ---------------------------------------------------------------- T13
    try:
        wait_for_mlflow(30)
        reachable = True
    except RuntimeError as exc:
        reachable = False
        print(exc)
    check("T13a MLflow server reachable", reachable, tracking_uri())
    if reachable:
        mlflow.set_tracking_uri(tracking_uri())
        client = MlflowClient()
        exp = client.get_experiment_by_name(EXPERIMENT)
        runs = (client.search_runs([exp.experiment_id], "attributes.status = 'FINISHED' and tags.is_experimental = 'true'",
                                   order_by=["attributes.start_time DESC"], max_results=1)
                if exp else [])
        run = runs[0] if runs else None
        needed_params = {"train_years", "test_year", "features", "dataset_delta_version", "chosen_candidate"}
        needed_metrics = {"test_auc", "test_f1_flip", "test_accuracy"}
        ok = bool(run) and needed_params <= set(run.data.params) and needed_metrics <= set(run.data.metrics)
        check("T13b run with params (features, periods, dataset version) and metrics", ok,
              f"run={run.info.run_id if run else None} "
              f"test_auc={run.data.metrics.get('test_auc') if run else None}")
        if run:
            test_year = int(run.data.params.get("test_year", 0))
            train_years = {int(y) for y in run.data.params.get("train_years", "").split(",") if y}
            check("T12d test year strictly after the training years", train_years and test_year > max(train_years),
                  f"train={sorted(train_years)} test={test_year}")
            artifacts = {a.path for a in client.list_artifacts(run.info.run_id)}
            reports = {a.path for a in client.list_artifacts(run.info.run_id, "reports")}
            check("T13c model artifact + reports stored (MinIO bucket mlflow)",
                  "model" in artifacts and any(r.endswith(".md") for r in reports),
                  f"artifacts={sorted(artifacts)} reports={sorted(reports)}")
        try:
            mv = client.get_model_version_by_alias(MODEL_NAME, MODEL_ALIAS)
            check("T13d registered model with alias 'current'", True, f"{MODEL_NAME} v{mv.version}")
        except Exception as exc:  # noqa: BLE001
            check("T13d registered model with alias 'current'", False, str(exc).splitlines()[0])

    # ------------------------------------------------- live scoring (optional)
    run_id = args.run_id or latest_live_run(spark)
    if run_id and not register_gold(spark, ["state_predictions"]):
        pred = spark.table("gold_state_predictions").filter(F.col("run_id") == check_run_id(run_id))
        n = pred.count()
        bad = pred.filter(F.col("flip_probability").isNotNull() & ~F.col("flip_probability").between(0, 1)).count()
        check("T12e live run scored (state x snapshot)", n > 0 and bad == 0, f"run={run_id} rows={n:,} bad={bad}")
    else:
        print("[INFO] no scored simulation run yet: make predict-live (optional for T12/T13)")
    spark.stop()

    failed = [n for n, ok in results if not ok]
    print(f"\n{len(results) - len(failed)}/{len(results)} checks passed")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
