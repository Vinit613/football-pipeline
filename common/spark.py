"""Spark session factory configured for S3A (MinIO/S3) + Postgres JDBC.

The transform jobs read raw JSON from the object store via the ``s3a://``
connector -- exactly how an AWS Glue / EMR job reads from ``s3://``. The only
differences on AWS are the path scheme and the credentials provider; the
DataFrame transformation logic is identical. See docs/aws_deployment.md.

The S3A + Postgres JDBC jars are baked into the image (Dockerfile downloads
them into pyspark's jars dir), so no network/ivy resolution is needed at run
time.
"""
from __future__ import annotations

from pyspark.sql import SparkSession

from config import settings

# Spark 3.5 on Java 17 needs these module opens for the driver JVM. PySpark's
# launcher usually adds them, but we set them explicitly so the job also works
# when launched outside the bundled launcher (e.g. some test runners).
_JAVA17_OPTS = " ".join(
    f"--add-opens=java.base/{pkg}=ALL-UNNAMED"
    for pkg in (
        "java.lang", "java.lang.invoke", "java.lang.reflect", "java.io",
        "java.net", "java.nio", "java.util", "java.util.concurrent",
        "java.util.concurrent.atomic", "sun.nio.ch", "sun.nio.cs",
        "sun.security.action", "sun.util.calendar",
    )
)


def get_spark(app_name: str = "football-transform") -> SparkSession:
    cfg = settings.S3
    builder = (
        SparkSession.builder.appName(app_name)
        # Local mode: one JVM is both driver and executor, so this heap must
        # hold the whole working set. Cap cores + shuffle partitions to keep
        # concurrent whole-file JSON parsing within the heap.
        .master(f"local[{settings.SPARK.cores}]")
        .config("spark.driver.memory", settings.SPARK.driver_memory)
        .config("spark.driver.extraJavaOptions", _JAVA17_OPTS)
        .config("spark.sql.shuffle.partitions", str(settings.SPARK.shuffle_partitions))
        .config("spark.sql.session.timeZone", "UTC")
        # ---- S3A connector (-> MinIO locally, S3 on AWS) ----
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.access.key", cfg.access_key)
        .config("spark.hadoop.fs.s3a.secret.key", cfg.secret_key)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config(
            "spark.hadoop.fs.s3a.aws.credentials.provider",
            "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
        )
    )
    if cfg.endpoint_url:
        builder = builder.config("spark.hadoop.fs.s3a.endpoint", cfg.endpoint_url)

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def s3a_path(key: str, bucket: str | None = None) -> str:
    bucket = bucket or settings.S3.raw_bucket
    return f"s3a://{bucket}/{key}"


def write_jdbc(df, table: str, mode: str = "append") -> None:
    """Write a Spark DataFrame to a Postgres table over JDBC."""
    wh = settings.WAREHOUSE
    (
        df.write.format("jdbc")
        .option("url", wh.jdbc_url)
        .option("dbtable", table)
        .option("user", wh.user)
        .option("password", wh.password)
        .option("driver", "org.postgresql.Driver")
        .option("batchsize", "5000")
        .mode(mode)
        .save()
    )
