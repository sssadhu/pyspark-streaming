"""
spark_session.py
----------------
SparkSession factory with all configs for Kafka, Snowflake, Delta Lake, and S3.
Supports local dev, staging, and production environments.

Author: Sudheer Sadhu
"""

import os
from pyspark.sql import SparkSession


def create_spark_session(app_name: str, env: str = "production") -> SparkSession:
    """
    Build and return a configured SparkSession.

    Packages required (pass via spark-submit --packages or PYSPARK_SUBMIT_ARGS):
      - org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.0
      - net.snowflake:spark-snowflake_2.12:2.15.0-spark_3.4
      - net.snowflake:snowflake-jdbc:3.14.4
      - io.delta:delta-core_2.12:2.4.0
      - org.apache.hadoop:hadoop-aws:3.3.4
    """

    builder = SparkSession.builder.appName(app_name)

    # ── Delta Lake ─────────────────────────────────────────────────────────
    builder = builder \
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")

    # ── S3 / AWS ───────────────────────────────────────────────────────────
    builder = builder \
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
        .config("spark.hadoop.fs.s3a.aws.credentials.provider",
                "com.amazonaws.auth.InstanceProfileCredentialsProvider") \
        .config("spark.hadoop.fs.s3a.path.style.access", "true")

    # ── Snowflake ──────────────────────────────────────────────────────────
    builder = builder \
        .config("spark.snowflake.account",   os.environ.get("SNOWFLAKE_ACCOUNT", "")) \
        .config("spark.snowflake.user",      os.environ.get("SNOWFLAKE_USER", "")) \
        .config("spark.snowflake.database",  os.environ.get("SNOWFLAKE_DATABASE", "ENTERPRISE_DB")) \
        .config("spark.snowflake.warehouse", os.environ.get("SNOWFLAKE_WAREHOUSE", "PIPELINE_WH")) \
        .config("spark.snowflake.role",      os.environ.get("SNOWFLAKE_ROLE", "SVC_PIPELINE_ROLE"))

    # ── Kafka ──────────────────────────────────────────────────────────────
    builder = builder \
        .config("spark.kafka.bootstrap.servers",  os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "")) \
        .config("spark.kafka.security.protocol",  "SASL_SSL") \
        .config("spark.kafka.sasl.mechanism",     "PLAIN")

    # ── Env-specific tuning ────────────────────────────────────────────────
    if env == "local":
        builder = builder \
            .master("local[*]") \
            .config("spark.sql.shuffle.partitions", "4") \
            .config("spark.executor.memory", "2g") \
            .config("spark.driver.memory", "2g")
    elif env == "staging":
        builder = builder \
            .config("spark.sql.shuffle.partitions", "50") \
            .config("spark.executor.memory", "4g") \
            .config("spark.executor.cores", "2") \
            .config("spark.executor.instances", "2")
    else:  # production
        builder = builder \
            .config("spark.sql.shuffle.partitions", "200") \
            .config("spark.executor.memory", "8g") \
            .config("spark.executor.cores", "4") \
            .config("spark.executor.instances", "8") \
            .config("spark.sql.adaptive.enabled", "true") \
            .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
            .config("spark.sql.adaptive.skewJoin.enabled", "true") \
            .config("spark.streaming.stopGracefullyOnShutdown", "true") \
            .config("spark.sql.streaming.stateStore.providerClass",
                    "org.apache.spark.sql.execution.streaming.state.HDFSBackedStateStoreProvider")

    # ── Common performance configs ─────────────────────────────────────────
    builder = builder \
        .config("spark.sql.parquet.compression.codec", "snappy") \
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer") \
        .config("spark.sql.streaming.schemaInference", "true") \
        .config("spark.sql.streaming.metricsEnabled", "true") \
        .config("spark.ui.enabled", "true")

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
