"""The guide's validation rule (section 14): with no data yet, every page shows an explicit
"waiting for data" message, never a technical error.

Runs each page with Streamlit's AppTest (headless, no browser) against a database
address where nothing listens, so the connection fails at once.
"""
import os
import pathlib
import unittest

os.environ.update({"DASHBOARD_DB_HOST": "127.0.0.1", "DASHBOARD_DB_PORT": "1",
                   "DASHBOARD_DB_USER": "nobody", "DASHBOARD_DB_PASSWORD": "x"})

from streamlit.testing.v1 import AppTest  # noqa: E402

VIEWS = pathlib.Path(__file__).resolve().parent.parent / "views"
PAGES = ["live.py", "swing.py", "history.py", "quality.py"]


class TestPagesWithoutDatabase(unittest.TestCase):
    def test_every_page_waits_instead_of_failing(self):
        for page in PAGES:
            with self.subTest(page=page):
                at = AppTest.from_file(str(VIEWS / page), default_timeout=60).run()
                self.assertEqual(len(at.exception), 0, [e.value for e in at.exception])
                messages = " ".join(i.value for i in at.info)
                self.assertIn("Waiting for data", messages)
                self.assertNotIn("Traceback", messages)
                self.assertNotIn("password", messages.lower())


if __name__ == "__main__":
    unittest.main()
