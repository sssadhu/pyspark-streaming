"""
claims_stream_processor.py
--------------------------
PySpark Structured Streaming job: Kafka claims.raw → Snowflake + Delta Lake

Flow:
  1. Read raw claim events from Confluent Kafka topic (claims.raw)
  2. Deserialize JSON payload
  3. Apply schema, parse fields, validate
  4. Enrich with HCC/ICD reference data (broadcast join)
  5. Write to:
     - Snowflake STAGING.CLAIMS_STREAM_RAW (foreachBatch, micro-batch)
     - Delta Lake s3://bucket/delta/claims/ (continuous bronze layer)
     - DLQ topic: claims.dlq (malformed records)

Trigger: 30-second micro-batch
Checkpointing: S3 (exactly-once semantics)

Author: Sudheer Sadhu
"""

import argparse
import os
from datetime import datetime, timezone

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType, DoubleType, IntegerType,
    StringType, StructField, StructType, TimestampType,
)

from utils.spark_session import create_spark_session
from utils.snowflake_sink import SnowflakeSink
from utils.checkpoint_manager import CheckpointManager
from utils.kafka_utils import build_kafka_read_options, get_dlq_writer


# ── Schema ────────────────────────────────────────────────────────────────────

CLAIM_SCHEMA = StructType([
    StructField("claim_id",         StringType(),    False),
    StructField("member_id",        StringType(),    False),
    StructField("claim_type",       StringType(),    True),
    StructField("claim_status",     StringType(),    True),
    StructField("cms_program",      StringType(),    True),
    StructField("icd_codes",        StringType(),    True),   # JSON array string
    StructField("service_start_dt", StringType(),    True),
    StructField("service_end_dt",   StringType(),    True),
    StructField("billed_amount",    DoubleType(),    True),
    StructField("provider_npi",     StringType(),    True),
    StructField("facility_code",    StringType(),    True),
    StructField("event_timestamp",  TimestampType(), True),
    StructField("source_system",    StringType(),    True),
])


# ── Transformations ───────────────────────────────────────────────────────────

def parse_claims(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    """
    Parse raw Kafka value bytes → structured claim records.
    Returns (valid_df, invalid_df) for routing to sink vs DLQ.
    """
    parsed = df.select(
        F.col("key").cast("string").alias("kafka_key"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        F.col("timestamp").alias("kafka_timestamp"),
        F.from_json(
            F.col("value").cast("string"),
            CLAIM_SCHEMA
        ).alias("data")
    ).select(
        "kafka_key", "kafka_partition", "kafka_offset", "kafka_timestamp",
        "data.*"
    )

    # Add ingestion metadata
    parsed = parsed.withColumn("_ingested_at", F.current_timestamp()) \
                   .withColumn("_job_run_id",   F.lit(os.getenv("JOB_RUN_ID", "local"))) \
                   .withColumn("_source_topic", F.lit("claims.raw"))

    # Validate: required fields must be non-null
    valid_df = parsed.filter(
        F.col("claim_id").isNotNull() &
        F.col("member_id").isNotNull() &
        F.col("billed_amount").isNotNull()
    )

    invalid_df = parsed.filter(
        F.col("claim_id").isNull() |
        F.col("member_id").isNull() |
        F.col("billed_amount").isNull()
    ).withColumn("dlq_reason", F.lit("missing_required_fields"))

    return valid_df, invalid_df


def enrich_with_hcc(df: DataFrame, spark: SparkSession) -> DataFrame:
    """
    Broadcast join with ICD→HCC crosswalk reference table.
    Using broadcast hint because reference table is small (<50MB).
    """
    hcc_ref = spark.read \
        .format("snowflake") \
        .options(**{
            "sfURL":      f"{os.environ['SNOWFLAKE_ACCOUNT']}.snowflakecomputing.com",
            "sfUser":     os.environ["SNOWFLAKE_USER"],
            "sfDatabase": "REFERENCE_DB",
            "sfSchema":   "PUBLIC",
            "sfWarehouse": "PIPELINE_WH",
            "sfRole":     "SVC_PIPELINE_ROLE",
            "dbtable":    "ICD_HCC_CROSSWALK",
            "sfPrivateKey": os.environ.get("SNOWFLAKE_PRIVATE_KEY_B64", ""),
        }) \
        .load() \
        .select("ICD_CODE", "HCC_CODE", "HCC_DESCRIPTION", "RAF_WEIGHT") \
        .cache()  # cache small reference table in executor memory

    # Extract first ICD code from JSON array for join
    df_with_icd = df.withColumn(
        "primary_icd",
        F.get_json_object(F.col("icd_codes"), "$[0]")
    )

    enriched = df_with_icd.join(
        F.broadcast(hcc_ref),
        df_with_icd["primary_icd"] == hcc_ref["ICD_CODE"],
        how="left"
    )

    return enriched


def apply_business_rules(df: DataFrame) -> DataFrame:
    """Apply CMS business rules and derive additional fields."""
    return df \
        .withColumn(
            "service_start_dt",
            F.to_date(F.col("service_start_dt"), "yyyy-MM-dd")
        ) \
        .withColumn(
            "service_end_dt",
            F.to_date(F.col("service_end_dt"), "yyyy-MM-dd")
        ) \
        .withColumn(
            "service_year",
            F.year(F.col("service_start_dt"))
        ) \
        .withColumn(
            "service_month",
            F.month(F.col("service_start_dt"))
        ) \
        .withColumn(
            "days_of_service",
            F.datediff(F.col("service_end_dt"), F.col("service_start_dt"))
        ) \
        .withColumn(
            "risk_category",
            F.when(F.col("RAF_WEIGHT") >= 3.0, "HIGH")
             .when(F.col("RAF_WEIGHT") >= 1.5, "MEDIUM")
             .otherwise("LOW")
        ) \
        .withColumn(
            "cms_program_normalized",
            F.upper(F.trim(F.col("cms_program")))
        )


# ── Sink writers ──────────────────────────────────────────────────────────────

def write_to_snowflake(batch_df: DataFrame, batch_id: int) -> None:
    """foreachBatch writer: bulk-copy micro-batch to Snowflake staging."""
    if batch_df.isEmpty():
        return

    row_count = batch_df.count()
    print(f"[Batch {batch_id}] Writing {row_count} rows to Snowflake STAGING.CLAIMS_STREAM_RAW")

    batch_df.write \
        .format("snowflake") \
        .options(**{
            "sfURL":       f"{os.environ['SNOWFLAKE_ACCOUNT']}.snowflakecomputing.com",
            "sfUser":      os.environ["SNOWFLAKE_USER"],
            "sfDatabase":  "ENTERPRISE_DB",
            "sfSchema":    "STAGING",
            "sfWarehouse": "PIPELINE_WH",
            "sfRole":      "SVC_PIPELINE_ROLE",
            "dbtable":     "CLAIMS_STREAM_RAW",
            "sfPrivateKey": os.environ.get("SNOWFLAKE_PRIVATE_KEY_B64", ""),
            "truncate_table": "off",
            "usestagingtable": "on",   # atomic swap — no partial loads
        }) \
        .mode("append") \
        .save()

    print(f"[Batch {batch_id}] Snowflake write complete: {row_count} rows")


def write_to_delta(df: DataFrame, delta_path: str, checkpoint_path: str):
    """Write enriched stream to Delta Lake bronze layer."""
    return df.writeStream \
        .format("delta") \
        .outputMode("append") \
        .option("checkpointLocation", checkpoint_path) \
        .option("mergeSchema", "true") \
        .partitionBy("service_year", "service_month", "cms_program_normalized") \
        .trigger(processingTime="30 seconds") \
        .start(delta_path)


# ── Main job ──────────────────────────────────────────────────────────────────

def main(env: str = "production") -> None:
    spark = create_spark_session("claims-stream-processor", env=env)
    checkpoint_mgr = CheckpointManager(base_path=os.environ.get("CHECKPOINT_BASE", "s3a://your-bucket/checkpoints"))

    # ── Read from Kafka ────────────────────────────────────────────────────
    raw_stream = spark.readStream \
        .format("kafka") \
        .options(**build_kafka_read_options(
            topic="claims.raw",
            group_id="claims-stream-processor-cg",
            env=env,
        )) \
        .option("startingOffsets", "latest") \
        .option("failOnDataLoss", "false") \
        .option("maxOffsetsPerTrigger", 50_000) \
        .load()

    # ── Parse + validate ───────────────────────────────────────────────────
    valid_stream, invalid_stream = parse_claims(raw_stream)

    # ── Enrich + business rules ────────────────────────────────────────────
    enriched_stream = enrich_with_hcc(valid_stream, spark)
    final_stream    = apply_business_rules(enriched_stream)

    # ── Add watermark for late data (events up to 2 hours late) ───────────
    watermarked = final_stream.withWatermark("event_timestamp", "2 hours")

    # ── Write 1: Snowflake (foreachBatch) ──────────────────────────────────
    sf_query = watermarked.writeStream \
        .foreachBatch(write_to_snowflake) \
        .option("checkpointLocation", checkpoint_mgr.path("claims-snowflake")) \
        .trigger(processingTime="30 seconds") \
        .start()

    # ── Write 2: Delta Lake (bronze layer) ────────────────────────────────
    delta_query = write_to_delta(
        df=watermarked,
        delta_path=os.environ.get("DELTA_CLAIMS_PATH", "s3a://your-bucket/delta/claims/"),
        checkpoint_path=checkpoint_mgr.path("claims-delta"),
    )

    # ── Write 3: DLQ → Kafka ──────────────────────────────────────────────
    dlq_query = invalid_stream.selectExpr(
        "CAST(claim_id AS STRING) AS key",
        "TO_JSON(STRUCT(*)) AS value"
    ).writeStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", os.environ["KAFKA_BOOTSTRAP_SERVERS"]) \
        .option("topic", "claims.dlq") \
        .option("checkpointLocation", checkpoint_mgr.path("claims-dlq")) \
        .trigger(processingTime="30 seconds") \
        .start()

    print("All streaming queries started. Awaiting termination...")
    spark.streams.awaitAnyTermination()


# ── Entrypoint ────────────────────────────────────────────────────────────────

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Claims Kafka → Snowflake + Delta streaming job")
    parser.add_argument("--env", default="production", choices=["local", "staging", "production"])
    args = parser.parse_args()
    main(env=args.env)
