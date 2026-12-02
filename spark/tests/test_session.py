"""Long-running Spark services must exit when their JVM is dead (no Spark needed).

    docker compose run --rm --no-deps spark python -m unittest tests.test_session -v

gold-live once kept "running" for hours after its JVM died, failing every round with
'Connection refused' while Docker saw a healthy container. jvm_is_gone() tells a
dead JVM from a transient error, so the watch loops exit and Docker restarts them.
"""
import unittest

from lakehouse.session import MAX_CONSECUTIVE_FAILURES, jvm_is_gone


class TestJvmIsGone(unittest.TestCase):
    def test_dead_jvm_messages(self):
        for exc in (ConnectionRefusedError(111, "Connection refused"),
                    RuntimeError("An error occurred while calling o42: Answer from Java side is empty"),
                    AttributeError("io does not exist in the JVM"),
                    RuntimeError("Cannot call methods on a stopped SparkContext.")):
            with self.subTest(exc=exc):
                self.assertTrue(jvm_is_gone(exc))

    def test_transient_errors_are_retried(self):
        for exc in (FileNotFoundError("s3a://silver/live_county_current"),
                    ValueError("run id 'x' is not valid"),
                    TimeoutError("PostgreSQL did not answer")):
            with self.subTest(exc=exc):
                self.assertFalse(jvm_is_gone(exc))

    def test_retry_budget_is_small(self):
        self.assertGreaterEqual(MAX_CONSECUTIVE_FAILURES, 2)
        self.assertLessEqual(MAX_CONSECUTIVE_FAILURES, 5)


if __name__ == "__main__":
    unittest.main()
