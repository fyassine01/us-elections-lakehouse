"""Chunk 1 acceptance test: proves the whole Spark foundation works.

  1. Spark 3.5.1 starts with the baked-in jars
  2. Delta Lake can WRITE / READ a table on MinIO through s3a://
  3. Delta ACID MERGE (upsert) works -> needed for Silver deduplication
     and for the "latest cumulative snapshot replaces, never sums" rule
  4. Delta time travel + history work -> needed for audit / lineage
  5. The Kafka connector loads and can read the election topic
  6. The PostgreSQL JDBC driver can read the warehouse

Run:  docker compose run --rm spark python jobs/smoke_test.py
"""
import sys

from delta.tables import DeltaTable
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from lakehouse.config import SETTINGS, table_path
from lakehouse.session import create_spark

TEST_TABLE = table_path("bronze", "_smoke_test")
SCHEMA = "county_fips string, state_po string, votes long"


class CheckFailed(Exception):
    pass


def check(label: str, condition: bool, detail: str = "") -> None:
    print(f"[{'PASS' if condition else 'FAIL'}] {label} {detail}".rstrip())
    if not condition:
        raise CheckFailed(label)


def delete_path(spark: SparkSession, path: str) -> None:
    """Recursively delete a path on MinIO through the Hadoop FileSystem API."""
    jvm = spark.sparkContext._jvm
    hpath = jvm.org.apache.hadoop.fs.Path(path)
    fs = hpath.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
    if fs.exists(hpath):
        fs.delete(hpath, True)


def run_checks(spark: SparkSession) -> None:
    check("Spark version is 3.5.1", spark.version == "3.5.1", f"(got {spark.version})")

    # --- 2. Delta write/read on MinIO
    v0 = spark.createDataFrame(
        [("04013", "AZ", 100), ("06037", "CA", 200), ("12086", "FL", 300)], SCHEMA
    )
    v0.write.format("delta").mode("overwrite").save(TEST_TABLE)
    count = spark.read.format("delta").load(TEST_TABLE).count()
    check("Delta write/read on s3a://bronze", count == 3, f"(rows={count})")

    # --- 3. MERGE: a newer cumulative snapshot of Maricopa (100 -> 150) and a
    # new county. The result must be 150, not 250: snapshots are replaced.
    updates = spark.createDataFrame([("04013", "AZ", 150), ("48201", "TX", 400)], SCHEMA)
    (
        DeltaTable.forPath(spark, TEST_TABLE).alias("t")
        .merge(updates.alias("u"), "t.county_fips = u.county_fips")
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )
    merged = spark.read.format("delta").load(TEST_TABLE)
    rows = merged.count()
    maricopa = merged.filter(F.col("county_fips") == "04013").first()["votes"]
    check("Delta MERGE replaces (does not add) a snapshot",
          rows == 4 and maricopa == 150, f"(rows={rows}, maricopa={maricopa})")

    # --- 4. Time travel + history
    old = spark.read.format("delta").option("versionAsOf", 0).load(TEST_TABLE)
    history = DeltaTable.forPath(spark, TEST_TABLE).history().select("version", "operation")
    ops = [r["operation"] for r in history.orderBy("version").collect()]
    check("Delta time travel (version 0)", old.count() == 3)
    check("Delta history", ops == ["WRITE", "MERGE"], f"(operations={ops})")

    # --- 5. Kafka connector (batch read of the topic, empty is fine)
    kafka_rows = (
        spark.read.format("kafka")
        .option("kafka.bootstrap.servers", SETTINGS.kafka_bootstrap)
        .option("subscribe", SETTINGS.kafka_topic)
        .option("startingOffsets", "earliest")
        .option("endingOffsets", "latest")
        .load()
        .count()
    )
    check("Kafka connector reads topic", kafka_rows >= 0,
          f"({SETTINGS.kafka_topic}: {kafka_rows} messages)")

    # --- 6. PostgreSQL JDBC
    SETTINGS.require("pg_password")
    states = spark.read.jdbc(SETTINGS.jdbc_url, "dw.dim_state",
                             properties=SETTINGS.jdbc_properties).count()
    check("PostgreSQL JDBC reads dw.dim_state", states == 51, f"(states={states})")


def main() -> int:
    spark = create_spark("smoke-test")
    # Start from a clean slate: a crashed earlier run must not leave a table
    # whose old versions would make the time-travel check pass by accident.
    delete_path(spark, TEST_TABLE)
    try:
        run_checks(spark)
    except CheckFailed:
        return 1
    finally:
        # Test data must not stay in the lake (GDPR / hygiene rule).
        delete_path(spark, TEST_TABLE)
        print("Smoke test table removed.")
        spark.stop()
    print("\nALL CHECKS PASSED - the Spark + Delta + MinIO + Kafka + PostgreSQL foundation works.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
