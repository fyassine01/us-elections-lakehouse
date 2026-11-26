"""Unit tests of the Spark job runner's request validation (chunk 9). No HTTP, no Spark.

    docker compose run --rm --no-deps spark python -m unittest discover -s tests -v
"""
import pathlib
import unittest

from runner.server import ALLOWED_JOBS, validate

JOBS_DIR = pathlib.Path(__file__).resolve().parent.parent / "jobs"


class TestRunnerValidation(unittest.TestCase):
    def test_accepts_an_allowed_job(self):
        self.assertEqual(validate({"job": "gold_batch"}), ("gold_batch", []))
        self.assertEqual(validate({"job": "publish_dw", "args": ["--scope", "live", "--run-id", "swing2020"]}),
                         ("publish_dw", ["--scope", "live", "--run-id", "swing2020"]))

    def test_refuses_unknown_jobs_and_paths(self):
        for job in ("stream_bronze", "../../bin/sh", "gold_batch.py", None, 3):
            with self.assertRaises(ValueError, msg=job):
                validate({"job": job})

    def test_refuses_shell_characters_in_args(self):
        for arg in ("; rm -rf /", "$(id)", "a b", "`x`", "x|y", "", "--x=" + "a" * 300):
            with self.assertRaises(ValueError, msg=arg):
                validate({"job": "gold_batch", "args": [arg]})

    def test_airflow_never_drives_the_stream(self):
        with self.assertRaises(ValueError):
            validate({"job": "silver_live"})                         # continuous mode refused
        self.assertEqual(validate({"job": "silver_live", "args": ["--once"]})[0], "silver_live")
        with self.assertRaises(ValueError):
            validate({"job": "gold_live", "args": ["--watch", "30"]})

    def test_every_allowed_job_exists(self):
        missing = [j for j in ALLOWED_JOBS if not (JOBS_DIR / f"{j}.py").is_file()]
        self.assertEqual(missing, [])


if __name__ == "__main__":
    unittest.main()
