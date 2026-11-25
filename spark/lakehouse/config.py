"""Central configuration, read once from environment variables.

Every job imports paths and settings from here instead of hard-coding them,
so renaming a bucket or a table is a one-line change. Docker Compose passes
each variable explicitly (see the spark service in docker-compose.yml).
"""
import os
from dataclasses import dataclass


def _env(name: str, default: str = "") -> str:
    return os.getenv(name) or default


@dataclass(frozen=True)
class Settings:
    s3_endpoint: str = _env("S3_ENDPOINT", "http://minio:9000")
    s3_access_key: str = _env("S3_ACCESS_KEY")
    s3_secret_key: str = _env("S3_SECRET_KEY")

    kafka_bootstrap: str = _env("KAFKA_BOOTSTRAP", "kafka:9092")
    kafka_topic: str = _env("KAFKA_TOPIC", "election_results")
    kafka_dlq_topic: str = _env("KAFKA_DLQ_TOPIC", "election_results_dlq")

    pg_host: str = _env("POSTGRES_HOST", "postgres")
    pg_port: str = _env("POSTGRES_PORT", "5432")
    pg_db: str = _env("POSTGRES_DB", "elections_dw")
    pg_user: str = _env("POSTGRES_USER", "lakehouse")
    pg_password: str = _env("POSTGRES_PASSWORD")

    spark_master: str = _env("SPARK_MASTER", "local[*]")
    driver_memory: str = _env("SPARK_DRIVER_MEMORY", "2g")
    shuffle_partitions: str = _env("SPARK_SHUFFLE_PARTITIONS", "4")

    mlflow_tracking_uri: str = _env("MLFLOW_TRACKING_URI", "http://mlflow:5000")

    @property
    def jdbc_url(self) -> str:
        return f"jdbc:postgresql://{self.pg_host}:{self.pg_port}/{self.pg_db}"

    @property
    def jdbc_properties(self) -> dict:
        return {
            "user": self.pg_user,
            "password": self.pg_password,
            "driver": "org.postgresql.Driver",
        }

    def require(self, *fields: str) -> None:
        """Fail fast with a clear message when a needed setting is empty."""
        missing = [f for f in fields if not getattr(self, f)]
        if missing:
            raise RuntimeError(
                f"Missing settings {missing}: is .env created and passed by Compose?"
            )


SETTINGS = Settings()

# Medallion buckets (created by the minio-init service).
BRONZE, SILVER, GOLD = "bronze", "silver", "gold"
LAYERS = (BRONZE, SILVER, GOLD)


def table_path(layer: str, table: str) -> str:
    """Physical location of a Delta table, e.g. s3a://silver/history_county."""
    if layer not in LAYERS:
        raise ValueError(f"Unknown layer {layer!r}, expected one of {LAYERS}")
    return f"s3a://{layer}/{table}"


def landing_path(source: str) -> str:
    """Raw files dropped by NiFi before Spark turns them into Bronze Delta."""
    return f"s3a://{BRONZE}/landing/{source}"


def checkpoint_path(layer: str, stream_name: str) -> str:
    """Structured Streaming checkpoint, stored next to the table it feeds."""
    if layer not in LAYERS:
        raise ValueError(f"Unknown layer {layer!r}, expected one of {LAYERS}")
    return f"s3a://{layer}/_checkpoints/{stream_name}"


def quarantine_path(dataset: str) -> str:
    """Rejected rows of a dataset (kept, never silently dropped)."""
    return f"s3a://{SILVER}/_quarantine/{dataset}"
