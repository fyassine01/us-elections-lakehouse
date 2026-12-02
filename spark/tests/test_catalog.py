"""Unit tests of the data catalogue and lineage (chunk 12). No Spark, no MinIO, no database.

    docker compose run --rm --no-deps -v "$(pwd)/docs:/docs:ro" spark \
        python -m unittest tests.test_catalog -v                      # make catalog-test
"""
import copy
import os
import pathlib
import re
import unittest

from lakehouse import catalog

APP = pathlib.Path(__file__).resolve().parent.parent          # /app in the image, spark/ on the host
CANDIDATES = [os.getenv("CATALOG_PATH", ""), "/docs/catalog.yml", str(APP.parent / "docs" / "catalog.yml")]
CATALOG = next((p for p in CANDIDATES if p and pathlib.Path(p).is_file()), None)


def tiny() -> dict:
    ds = dict(kind="delta", layer="bronze", description="d", grain="g", source="s", produced_by="job",
              frequency="f", quality="q", owner="o", sensitivity="public", retention="r")
    return {"owners": {"o": "owner"}, "sensitivity_levels": {"public": "p"}, "datasets": [
        {**ds, "name": "a", "path": "s3a://bronze/a", "inputs": []},
        {**ds, "name": "b", "path": "s3a://bronze/b", "inputs": ["a"], "produced_by": "job2"},
    ]}


class TestValidation(unittest.TestCase):
    def test_tiny_catalogue_is_valid(self):
        self.assertEqual(catalog.validate(tiny()), [])

    def test_problems_are_reported(self):
        doc = tiny()
        doc["datasets"][1]["inputs"] = ["ghost"]
        doc["datasets"][1]["owner"] = "nobody"
        del doc["datasets"][0]["grain"]
        doc["datasets"].append(copy.deepcopy(doc["datasets"][0]))
        errors = "\n".join(catalog.validate(doc))
        for expected in ("'grain' is missing", "duplicate name", "owner 'nobody'", "input 'ghost'"):
            self.assertIn(expected, errors)

    def test_cycle_is_detected(self):
        doc = tiny()
        doc["datasets"][0]["inputs"] = ["b"]
        cycle = catalog.find_cycle(doc)
        self.assertIsNotNone(cycle)
        self.assertEqual(cycle[0], cycle[-1])
        self.assertTrue(any("cycle" in e for e in catalog.validate(doc)))

    def test_jobs_and_impact(self):
        doc = tiny()
        self.assertEqual(catalog.jobs(doc)["job2"], {"inputs": ["a"], "outputs": ["b"]})
        self.assertEqual(catalog.downstream(doc, "a"), ["b"])
        self.assertIn("a --> b", catalog.mermaid(doc))


@unittest.skipUnless(CATALOG, "docs/catalog.yml not mounted: add -v \"$(pwd)/docs:/docs:ro\"")
class TestProjectCatalogue(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.doc = catalog.load(CATALOG)

    def test_project_catalogue_is_valid(self):
        self.assertEqual(catalog.validate(self.doc), [])

    def test_every_table_written_by_the_code_is_catalogued(self):
        """Static scan of the jobs: a new Delta table without a catalogue entry fails here, before any run."""
        layer = {"BRONZE": "bronze", "SILVER": "silver", "GOLD": "gold"}
        written = set()
        for py in list((APP / "jobs").glob("*.py")) + list((APP / "lakehouse").glob("*.py")):
            text = py.read_text(encoding="utf-8")
            for lay, table in re.findall(r'table_path\((BRONZE|SILVER|GOLD|"\w+"), *"([\w/]+)"\)', text):
                written.add(f"s3a://{layer.get(lay, lay.strip(chr(34)))}/{table}")
            for table in re.findall(r'quarantine_path\("(\w+)"\)', text):
                written.add(f"s3a://silver/_quarantine/{table}")
            for table in re.findall(r'replace_run\(spark, \w+, "(\w+)"', text):
                written.add(f"s3a://gold/{table}")
        for sql_file in (APP / "sql" / "gold").glob("*.sql"):     # each Gold SQL file builds the table of its name
            written.add(f"s3a://gold/{sql_file.stem}")
        written.discard("s3a://bronze/_smoke_test")          # created and deleted by the chunk-1 smoke test
        self.assertGreater(len(written), 15)
        self.assertEqual(sorted(written - set(catalog.delta_paths(self.doc))), [])

    def test_every_warehouse_object_of_the_sql_is_catalogued(self):
        names = set()
        for sql_file in (APP.parent / "postgres" / "init").glob("*.sql") if (APP.parent / "postgres").is_dir() else []:
            names |= set(re.findall(r"CREATE (?:TABLE IF NOT EXISTS|OR REPLACE VIEW) (\w+)",
                                    sql_file.read_text(encoding="utf-8")))
        if not names:
            self.skipTest("postgres/init not visible from here (run on the host or mount it)")
        self.assertEqual(sorted(names - set(o.split(".", 1)[1] for o in catalog.warehouse_objects(self.doc))), [])

    def test_lineage_reaches_the_dashboard(self):
        impact = catalog.downstream(self.doc, "source.medsl_csv")
        for name in ("bronze.medsl_history", "silver.history_county", "gold.state_history",
                     "dw.fact_state_history", "app.streamlit_dashboard"):
            self.assertIn(name, impact)
        self.assertIn("app.grafana", catalog.downstream(self.doc, "source.simulator"))

    def test_render(self):
        md = catalog.render_catalog(self.doc, {}, "now")
        self.assertIn("| Sensitivity |", md)
        self.assertIn("not an automated metadata service", md.replace("\n", " ").replace("> ", ""))
        self.assertIn("```mermaid", catalog.render_lineage(self.doc, "now"))


if __name__ == "__main__":
    unittest.main()
