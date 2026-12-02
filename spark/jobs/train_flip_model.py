"""Train the experimental "state flip" model with Spark MLlib, track it in MLflow (T12, T13).

    docker compose run --rm spark python jobs/train_flip_model.py
    docker compose run --rm spark python jobs/train_flip_model.py --train-years 2008 2012 2016 --test-year 2020

Steps
  1. gold/ml_features  (Spark SQL, features from PREVIOUS elections only)
  2. candidates RF x2, GBT x2, chosen by TIME-ORDERED validation inside the
     training years (fit < V, validate on V). The test year is never used to choose.
  3. refit the chosen candidate on all training years, evaluate ONCE on the test year,
     compare with two naive baselines
  4. MLflow: parent run (params, metrics, dataset version, features, periods,
     model artifact, report) + one nested run per candidate; registered model
     "state_flip_classifier", alias "current"
  5. gold/state_flip_scores: probability for every state x election (train/test flagged)

This is a demonstration of an MLlib / MLOps pipeline on ~200 rows, NOT a
reliable electoral forecast (guide 10.3): the report says so.
"""
import argparse
import datetime as dt
import json
import os
import pathlib
import sys
import tempfile

os.environ.setdefault("GIT_PYTHON_REFRESH", "quiet")   # no git in the image: silence MLflow's warning

import mlflow  # noqa: E402
import mlflow.data  # noqa: E402,F401  (dataset lineage: mlflow.data.from_spark)
import mlflow.spark  # noqa: E402
from mlflow.tracking import MlflowClient  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from lakehouse import ml  # noqa: E402
from lakehouse.config import GOLD, table_path  # noqa: E402
from lakehouse.gold import register_gold, table_version, write_gold  # noqa: E402
from lakehouse.session import create_spark  # noqa: E402
from lakehouse.sql import run_sql  # noqa: E402
from lakehouse.tracking import EXPERIMENT, MODEL_ALIAS, MODEL_NAME, tracking_uri, wait_for_mlflow  # noqa: E402

REPORTS = pathlib.Path("/reports/ml")


def metrics_for_mlflow(prefix: str, m: dict) -> dict:
    return {f"{prefix}_{k}": float(v) for k, v in m.items() if isinstance(v, (int, float))}


def main() -> int:
    p = argparse.ArgumentParser()
    p.add_argument("--train-years", type=int, nargs="+", default=[2008, 2012, 2016])
    p.add_argument("--test-year", type=int, default=2020)
    p.add_argument("--threshold", type=float, default=None,
                   help="p(flip) at or above = predicted flip (default: tuned on the validation folds)")
    args = p.parse_args()
    if args.test_year <= max(args.train_years):
        p.error("the test year must come AFTER every training year (no training on the future)")

    wait_for_mlflow()
    mlflow.set_tracking_uri(tracking_uri())
    mlflow.set_experiment(EXPERIMENT)
    spark = create_spark("train-flip-model")

    # ---- 1. features table (Gold)
    missing = register_gold(spark, ["state_history", "county_features"])
    if missing:
        print(f"[ml] missing Gold tables {missing}: run 'make gold-batch' first (chunk 7).")
        return 1
    write_gold(run_sql(spark, "gold/ml_features"), "ml_features", ["election_year"])
    register_gold(spark, ["ml_features"])
    features_version = table_version(spark, GOLD, "ml_features")
    all_rows = spark.table("gold_ml_features")
    usable = all_rows.filter(F.col("features_complete") & F.col("label").isNotNull()).cache()
    dropped = all_rows.count() - usable.count()

    years = args.train_years + [args.test_year]
    per_year = {r["election_year"]: (r["n"], r["pos"]) for r in
                usable.filter(F.col("election_year").isin(years)).groupBy("election_year")
                      .agg(F.count("*").alias("n"), F.sum("label").alias("pos")).collect()}
    print(f"[ml] rows per year (rows, flips): {dict(sorted(per_year.items()))}; incomplete rows dropped: {dropped}")
    if args.test_year not in per_year or any(y not in per_year for y in args.train_years):
        print("[ml] a requested year has no complete rows (2000 and 2004 lack two previous elections).")
        return 1

    train = usable.filter(F.col("election_year").isin(args.train_years))
    test = usable.filter(F.col("election_year") == args.test_year)

    run_name = f"flip-{dt.datetime.utcnow():%Y%m%dT%H%M%S}"
    with mlflow.start_run(run_name=run_name) as parent:
        mlflow.set_tags({"project": "us-elections-lakehouse", "is_experimental": "true",
                         "warning": "demo of an MLlib pipeline on ~200 rows; not an electoral forecast"})
        mlflow.log_params({
            "train_years": ",".join(map(str, sorted(args.train_years))), "test_year": args.test_year,
            "split": "by election year (no random split)",
            "features": ",".join(ml.NUMERIC_FEATURES + ml.CATEGORICAL_FEATURES),
            "n_features": len(ml.NUMERIC_FEATURES) + len(ml.CATEGORICAL_FEATURES),
            "dataset_path": table_path(GOLD, "ml_features"), "dataset_delta_version": features_version,
            "train_rows": train.count(), "test_rows": test.count(), "class_weighting": "balanced (train only)",
        })
        try:   # MLflow dataset lineage (shown in the run's "Datasets" panel)
            mlflow.log_input(mlflow.data.from_spark(train, path=table_path(GOLD, "ml_features"),
                                                    version=str(features_version), name="ml_features_train"),
                             context="training")
        except Exception as exc:  # noqa: BLE001 - lineage is a bonus, the params above already hold it
            print(f"[ml] dataset lineage not logged: {exc}")

        # ---- 2. time-ordered validation of every candidate
        folds = ml.rolling_folds(args.train_years)
        scores, val_pairs = {}, {}
        for cand in ml.CANDIDATES:
            with mlflow.start_run(run_name=cand.name, nested=True):
                mlflow.log_params({"family": cand.family, **cand.params})
                fold_auc, val_pairs[cand.name] = [], []
                for fit_years, val_year in folds:
                    fit = train.filter(F.col("election_year").isin(fit_years))
                    val = train.filter(F.col("election_year") == val_year)
                    model = ml.build_pipeline(cand).fit(ml.add_class_weights(fit))
                    val_pred = ml.with_probability(model.transform(val), 0.5)
                    m = ml.evaluate(val_pred)
                    val_pairs[cand.name] += [(float(r["flip_probability"]), int(r[ml.LABEL]))
                                             for r in val_pred.select("flip_probability", ml.LABEL).collect()]
                    mlflow.log_metrics(metrics_for_mlflow(f"val{val_year}", m))
                    if "auc" in m:
                        fold_auc.append(m["auc"])
                scores[cand.name] = sum(fold_auc) / len(fold_auc) if fold_auc else float("nan")
                mlflow.log_metric("val_mean_auc", scores[cand.name])
                print(f"[ml] {cand.name:11s} validation AUC per fold -> mean {scores[cand.name]:.3f}", flush=True)

        valid_scores = {k: v for k, v in scores.items() if v == v}   # drop NaN
        best_name = max(valid_scores, key=valid_scores.get) if valid_scores else ml.CANDIDATES[0].name
        best = next(c for c in ml.CANDIDATES if c.name == best_name)
        mlflow.log_params({"chosen_candidate": best.name, "chosen_family": best.family,
                           **{f"model_{k}": v for k, v in best.params.items()}})

        # Decision threshold: tuned on the validation folds of the chosen model (training
        # years only, never the test year), unless --threshold forces one. predict_live.py
        # reads the "threshold" param of this run, so live scoring uses the same value.
        if args.threshold is None:
            threshold, tuning = ml.tune_threshold(val_pairs[best.name])
        else:
            threshold, tuning = args.threshold, {"method": "fixed (--threshold)"}
        mlflow.log_params({"threshold": threshold, "threshold_method": tuning["method"]})
        mlflow.log_metrics({f"val_threshold_{k}": float(v) for k, v in tuning.items()
                            if isinstance(v, (int, float)) and v == v})
        print(f"[ml] decision threshold {threshold:.3f} ({tuning['method']}: "
              f"{ {k: v for k, v in tuning.items() if k != 'method'} })", flush=True)

        # ---- 3. refit on all training years, evaluate once on the test year
        model = ml.build_pipeline(best).fit(ml.add_class_weights(train))
        train_pred = ml.with_probability(model.transform(train), threshold)
        test_pred = ml.with_probability(model.transform(test), threshold)
        m_train, m_test = ml.evaluate(train_pred), ml.evaluate(test_pred)
        base = ml.baselines(test_pred)
        mlflow.log_metrics({**metrics_for_mlflow("train", m_train), **metrics_for_mlflow("test", m_test),
                            **{f"baseline_{k}_{mk}": v for k, bm in base.items() for mk, v in bm.items()}})
        importances = ml.feature_importances(model, test_pred)

        # ---- 4. artifacts + registry
        scored = (ml.with_probability(model.transform(usable), threshold)
                    .withColumn("split", F.when(F.col("election_year").isin(args.train_years), "train")
                                          .when(F.col("election_year") == args.test_year, "test")
                                          .otherwise("not_used"))
                    .select("election_year", "state_po", "census_region", "prev_winner_party",
                            "actual_winner_party", "label", "flip_probability", "predicted_flip", "split",
                            "prev_margin_pct")
                    .withColumn("model_name", F.lit(MODEL_NAME))
                    .withColumn("mlflow_run_id", F.lit(parent.info.run_id)))
        test_rows = [r.asDict() for r in scored.filter(F.col("split") == "test")
                                              .orderBy(F.desc("flip_probability")).collect()]
        with tempfile.TemporaryDirectory() as tmp:
            out = pathlib.Path(tmp)
            (out / "features.json").write_text(json.dumps({
                "numeric": ml.NUMERIC_FEATURES, "categorical": ml.CATEGORICAL_FEATURES,
                "forbidden": sorted(ml.FORBIDDEN_FEATURES)}, indent=2), encoding="utf-8")
            (out / "feature_importances.json").write_text(json.dumps(importances, indent=2), encoding="utf-8")
            (out / "metrics.json").write_text(json.dumps(
                {"validation_mean_auc": scores, "train": m_train, "test": m_test, "baselines": base},
                indent=2, default=str), encoding="utf-8")
            (out / "test_predictions.json").write_text(json.dumps(test_rows, indent=2, default=str), encoding="utf-8")
            mlflow.log_artifacts(tmp, artifact_path="reports")

        mlflow.spark.log_model(model, artifact_path="model", registered_model_name=MODEL_NAME,
                               pip_requirements=["pyspark==3.5.1"], dfs_tmpdir="/tmp/mlflow_dfs")
        client = MlflowClient()
        versions = client.search_model_versions(f"name='{MODEL_NAME}' and run_id='{parent.info.run_id}'")
        version = max(int(v.version) for v in versions)
        client.set_registered_model_alias(MODEL_NAME, MODEL_ALIAS, str(version))
        client.set_model_version_tag(MODEL_NAME, str(version), "test_year", str(args.test_year))

        # ---- 5. scores table (Gold) + readable report
        write_gold(scored.withColumn("model_version", F.lit(str(version))), "state_flip_scores",
                   ["election_year"])
        report = REPORTS / f"{run_name}.md"
        REPORTS.mkdir(parents=True, exist_ok=True)
        report.write_text(model_card(run_name, parent.info.run_id, version, args, per_year, scores,
                                     best, m_train, m_test, base, importances, test_rows, threshold, tuning),
                          encoding="utf-8")
        mlflow.log_artifact(str(report), artifact_path="reports")

    print(f"\n[ml] chosen {best.name} | test {args.test_year}: AUC={m_test.get('auc', float('nan')):.3f} "
          f"F1(flip)={m_test['f1_flip']:.3f} accuracy={m_test['accuracy']:.3f} | baselines {base}")
    print(f"[ml] MLflow run {parent.info.run_id}, model {MODEL_NAME} v{version} alias '{MODEL_ALIAS}'")
    print(f"[ml] UI http://localhost:5000  | report reports/ml/{run_name}.md")
    spark.stop()
    return 0


def model_card(run_name, run_id, version, args, per_year, scores, best, m_train, m_test, base,
               importances, test_rows, threshold, tuning) -> str:
    def f(v):
        return f"{v:.3f}" if isinstance(v, float) else str(v)
    lines = [
        f"# Model card: {MODEL_NAME} v{version} ({run_name})", "",
        f"MLflow run `{run_id}`. **Experimental**: a demonstration of a Spark MLlib + MLflow pipeline.", "",
        "## Question and data", "",
        "Will a state's winning party change compared with the previous presidential election?",
        f"One row per state and election, {sum(n for n, _ in per_year.values())} rows in the years used "
        f"(rows, flips per year: {dict(sorted(per_year.items()))}).",
        "Every feature comes from elections BEFORE the target year (no leakage, unit-tested).", "",
        "## Protocol", "",
        f"- Train years {sorted(args.train_years)}, test year {args.test_year} (split by year, never at random).",
        "- Candidates compared by time-ordered validation inside the training years: "
        + ", ".join(f"{k} AUC={f(v)}" for k, v in scores.items()) + f". Chosen: **{best.name}**.",
        "- Balanced class weights computed on the training rows only.",
        f"- Decision threshold {threshold:.3f} ({tuning['method']}; validation F1 "
        f"{tuning.get('f1', float('nan')):.3f}). The test year never influences it.", "",
        "## Results", "",
        "| set | rows | flips | AUC | F1 (flip) | precision (flip) | recall (flip) | accuracy |",
        "|---|---|---|---|---|---|---|---|",
    ]
    for name, m in (("train", m_train), (f"test {args.test_year}", m_test)):
        lines.append(f"| {name} | {m['rows']} | {m['positives']} | {f(m.get('auc', 'n/a'))} | {f(m['f1_flip'])} | "
                     f"{f(m['precision_flip'])} | {f(m['recall_flip'])} | {f(m['accuracy'])} |")
    lines += ["", "Baselines on the test year:", ""]
    lines += [f"- `{k}`: accuracy {f(v['accuracy'])}, F1 (flip) {f(v['f1_flip'])}" for k, v in base.items()]
    lines += ["", "## Test-year predictions (highest probability first)", "",
              "| state | previous winner | actual winner | flipped | p(flip) | predicted |", "|---|---|---|---|---|---|"]
    lines += [f"| {r['state_po']} | {r['prev_winner_party']} | {r['actual_winner_party']} | {r['label']} | "
              f"{r['flip_probability']:.3f} | {r['predicted_flip']} |" for r in test_rows[:15]]
    lines += ["", "## Most important features", ""]
    lines += [f"- {name}: {value:.3f}" for name, value in importances[:8]]
    lines += ["", "## Limits (read before quoting any number)", "",
              "- About 50 rows per election and a handful of flips: metrics move a lot with one state.",
              "- Three training elections cannot cover every political context; 2020 is a single test.",
              "- A high score does NOT prove a generalisable forecasting ability (guide 10.3).",
              "- ACS demographics for elections before 2016 come from the 2012 vintage (published after them).",
              "- The live view (state_predictions) reuses this pre-election probability; the model "
              "does not see live counts, which have no history to learn from.", ""]
    return "\n".join(lines)


if __name__ == "__main__":
    sys.exit(main())
