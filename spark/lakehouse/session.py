"""SparkSession factory: Delta Lake + MinIO (S3A) + Kafka + PostgreSQL JDBC.

All connector jars are already inside the image (see spark/jars.txt), so no
`spark.jars.packages` / Maven download happens when a session starts.
"""
from pyspark.sql import SparkSession

from lakehouse.config import SETTINGS


def create_spark(app_name: str, extra_conf: dict | None = None) -> SparkSession:
    s = SETTINGS
    s.require("s3_access_key", "s3_secret_key")

    builder = (
        SparkSession.builder.appName(app_name)
        .master(s.spark_master)
        .config("spark.driver.memory", s.driver_memory)
        # --- Delta Lake: SQL extensions (MERGE, DESCRIBE HISTORY, time travel)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        # --- MinIO through the S3A connector
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.endpoint", s.s3_endpoint)
        .config("spark.hadoop.fs.s3a.access.key", s.s3_access_key)
        .config("spark.hadoop.fs.s3a.secret.key", s.s3_secret_key)
        # MinIO needs the bucket in the path, not in the host name.
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled",
                str(s.s3_endpoint.startswith("https")).lower())
        # Only the keys above: never probe AWS instance metadata (hangs on a laptop).
        .config("spark.hadoop.fs.s3a.aws.credentials.provider",
                "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")
        .config("spark.hadoop.fs.s3a.fast.upload", "true")
        # --- Sensible defaults for a single-machine "cluster"
        .config("spark.sql.shuffle.partitions", s.shuffle_partitions)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.adaptive.enabled", "true")
        # Wide DQ rule arrays + stacked Window filters trigger exponential
        # Catalyst constraint propagation in Spark 3.5 (SPARK-37099).
        .config("spark.sql.constraintPropagation.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
        # --- Prometheus (chunk 11): driver metrics in Prometheus format on the Spark UI
        #     port, http://<container>:4040/metrics/prometheus, plus the rates of every
        #     streaming query. Metric names start with metrics_<app_name>_driver_...
        .config("spark.metrics.namespace", app_name)
        .config("spark.metrics.conf.*.sink.prometheusServlet.class",
                "org.apache.spark.metrics.sink.PrometheusServlet")
        .config("spark.metrics.conf.*.sink.prometheusServlet.path", "/metrics/prometheus")
        .config("spark.ui.prometheus.enabled", "true")
        .config("spark.sql.streaming.metricsEnabled", "true")
        # Delta: refuse VACUUM with a retention shorter than 7 days (default,
        # stated explicitly so time travel used for audit can't be destroyed).
        .config("spark.databricks.delta.retentionDurationCheck.enabled", "true")
    )
    for key, value in (extra_conf or {}).items():
        builder = builder.config(key, value)

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def create_local_spark(app_name: str = "unit-tests") -> SparkSession:
    """Delta-enabled local session with NO MinIO/Kafka, for unit tests only."""
    spark = (
        SparkSession.builder.appName(app_name)
        .master("local[2]")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.constraintPropagation.enabled", "false")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    return spark
