"""Unit tests of the ML part (chunk 8): leakage, time-ordered folds, the MLlib pipeline.

    docker compose run --rm --no-deps spark python -m unittest discover -s tests -v

No MinIO, no MLflow: the features SQL runs on hand-made views and the pipeline
trains on 24 synthetic rows.
"""
import unittest

from pyspark.sql import functions as F

from lakehouse import ml
from lakehouse.session import create_local_spark
from lakehouse.sql import run_sql

HISTORY = ("election_year int, state_po string, census_region string, margin_pct double, "
           "two_party_margin_pct double, other_share_pct double, winner_party string, "
           "total_votes long, flipped boolean")
FEATURES = "vintage int, state_po string, population long, median_income double, bachelor_plus long, pop_25plus long"


class Base(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = create_local_spark()


class TestNoLeakage(Base):
    def features_for(self, result_2016):
        margin, winner = result_2016
        rows = [
            (2008, "PA", "Northeast", 10.0, 10.2, 1.0, "DEMOCRAT", 6000, None),
            (2012, "PA", "Northeast", 5.0, 5.1, 1.5, "DEMOCRAT", 5800, False),
            (2016, "PA", "Northeast", margin, margin, 3.0, winner, 6100, winner != "DEMOCRAT"),
        ]
        self.spark.createDataFrame(rows, HISTORY).createOrReplaceTempView("gold_state_history")
        self.spark.createDataFrame([(2012, "PA", 12_000_000, 52000.0, 2_400_000, 8_000_000)], FEATURES) \
            .createOrReplaceTempView("gold_county_features")
        return run_sql(self.spark, "gold/ml_features").filter("election_year = 2016").first()

    def test_target_year_result_never_reaches_the_features(self):
        a = self.features_for((-0.7, "REPUBLICAN"))     # what really happened in 2016
        b = self.features_for((25.0, "DEMOCRAT"))       # a totally different 2016 result
        for col in ml.NUMERIC_FEATURES:
            self.assertEqual(a[col], b[col], f"feature {col} depends on the target year")
        self.assertEqual((a["label"], b["label"]), (1, 0))   # only the label changes
        self.assertEqual(a["prev_margin_pct"], 5.0)           # = margin of 2012
        self.assertEqual(a["margin_trend"], -5.0)             # 2012 - 2008
        self.assertTrue(a["features_complete"])

    def test_feature_list_has_no_target_column(self):
        self.assertFalse(set(ml.NUMERIC_FEATURES + ml.CATEGORICAL_FEATURES) & ml.FORBIDDEN_FEATURES)


class TestProtocol(Base):
    def test_rolling_folds_never_validate_on_the_past(self):
        self.assertEqual(ml.rolling_folds([2016, 2008, 2012]), [([2008], 2012), ([2008, 2012], 2016)])

    def test_pipeline_trains_and_outputs_probabilities(self):
        rows = []
        for i in range(24):
            close = i % 4 == 0                       # close previous margin -> flips
            margin = 1.0 + i * 0.1 if close else 15.0 + i
            rows.append((2008 + 4 * (i % 3), f"S{i}", ["South", "West", "Midwest", "Northeast"][i % 4],
                         1 if close else 0, margin, margin + 2, -2.0, abs(margin), margin, 1.5, 0.05,
                         1.0, 15.0, 55.0, 0.3))
        cols = ["election_year", "state_po", "census_region", "label"] + ml.NUMERIC_FEATURES
        df = self.spark.createDataFrame(rows, cols)
        weighted = ml.add_class_weights(df)
        weights = {r["label"]: r["w"] for r in weighted.groupBy("label").agg(F.first(ml.WEIGHT).alias("w")).collect()}
        self.assertAlmostEqual(weights[1], 24 / (2 * 6))    # balanced: n / (2 * positives)
        for cand in (ml.CANDIDATES[0], ml.CANDIDATES[2]):   # one random forest, one GBT
            pred = ml.with_probability(ml.build_pipeline(cand).fit(weighted).transform(df), 0.5)
            probs = [r["flip_probability"] for r in pred.collect()]
            self.assertTrue(all(0.0 <= p <= 1.0 for p in probs), cand.name)
            self.assertIn("f1_flip", ml.evaluate(pred))


class TestThreshold(unittest.TestCase):
    """Decision threshold tuned on validation predictions (pure Python, no Spark)."""

    def test_rare_flips_get_a_threshold_below_one_half(self):
        # the 2 flips score 0.40 and 0.35, every stable state 0.20 or less:
        # 0.5 would predict no flip at all, the tuned threshold catches both.
        pairs = [(0.40, 1), (0.35, 1)] + [(0.20, 0)] * 3 + [(0.05, 0)] * 20
        t, info = ml.tune_threshold(pairs)
        self.assertLessEqual(t, 0.35)
        self.assertGreater(t, 0.20)
        self.assertEqual((info["tp"], info["fp"], info["fn"]), (2, 0, 0))
        self.assertEqual(info["f1"], 1.0)

    def test_tie_keeps_the_higher_threshold(self):
        t, _ = ml.tune_threshold([(0.9, 1), (0.1, 0)])
        self.assertEqual(t, 0.9)          # 0.15 ... 0.9 all give F1 = 1: keep the strictest

    def test_no_flip_in_validation_falls_back_to_default(self):
        t, info = ml.tune_threshold([(0.3, 0), (0.6, 0)], default=0.5)
        self.assertEqual(t, 0.5)
        self.assertIn("default", info["method"])


if __name__ == "__main__":
    unittest.main()
