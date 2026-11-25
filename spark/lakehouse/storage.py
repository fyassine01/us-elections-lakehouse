"""Small helpers over the Hadoop FileSystem API (works for s3a:// and local paths)."""
from __future__ import annotations

from pyspark.sql import SparkSession


def _fs_and_path(spark: SparkSession, path: str):
    jvm = spark.sparkContext._jvm
    hpath = jvm.org.apache.hadoop.fs.Path(path)
    return hpath.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration()), hpath


def exists(spark: SparkSession, path: str) -> bool:
    fs, hpath = _fs_and_path(spark, path)
    return bool(fs.exists(hpath))


def list_children(spark: SparkSession, path: str, dirs: bool) -> list[str]:
    """Names (not full paths) of the sub-directories (dirs=True) or files under path."""
    fs, hpath = _fs_and_path(spark, path)
    if not fs.exists(hpath):
        return []
    return sorted(s.getPath().getName() for s in fs.listStatus(hpath) if bool(s.isDirectory()) == dirs)


def latest_partition(spark: SparkSession, base: str, key: str = "ingest_date") -> str | None:
    """Most recent `key=value` sub-directory value, e.g. '2026-11-25' (ISO dates sort as text)."""
    values = [name.split("=", 1)[1] for name in list_children(spark, base, dirs=True)
              if name.startswith(f"{key}=")]
    return max(values) if values else None
