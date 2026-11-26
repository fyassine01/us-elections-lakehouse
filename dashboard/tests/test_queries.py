"""Static checks of every SQL statement of the dashboard (no database needed)."""
import re
import unittest

from lib import queries

RELATION = re.compile(r"\b(?:FROM|JOIN)\s+(?!LATERAL\b)([A-Za-z_][\w.]*)", re.I)
WRITE_WORDS = re.compile(r"\b(INSERT|UPDATE|DELETE|MERGE|DROP|ALTER|CREATE|TRUNCATE|GRANT|COPY)\b", re.I)


class TestQueries(unittest.TestCase):
    def test_there_are_queries(self):
        self.assertGreaterEqual(len(queries.ALL), 15)

    def test_read_only(self):
        for name, sql in queries.ALL.items():
            self.assertRegex(sql.strip(), r"^(SELECT|WITH)\b", name)
            self.assertIsNone(WRITE_WORDS.search(sql), name)

    def test_parameters_are_bound_not_formatted(self):
        for name, sql in queries.ALL.items():
            self.assertNotIn("{", sql.replace("'{}'::jsonb", ""), name)    # no str.format / f-string holes
            self.assertNotIn("%", sql, name)                                 # no %-formatting either

    def test_only_the_dw_schema(self):
        for name, sql in queries.ALL.items():
            for relation in RELATION.findall(sql):
                # CTE-free statements: every relation is schema-qualified dw.<x>, except the
                # set-returning function jsonb_each_text after CROSS JOIN LATERAL
                self.assertTrue(relation.startswith("dw."), f"{name}: {relation}")

    def test_live_reads_never_sum_snapshots(self):
        # national totals group by snapshot: one row per state and snapshot is summed across states only
        self.assertIn("GROUP BY snapshot_ts", queries.LIVE_NATIONAL_TIMELINE)
        self.assertIn("DISTINCT ON (f.state_po)", queries.LIVE_LATEST)


if __name__ == "__main__":
    unittest.main()
