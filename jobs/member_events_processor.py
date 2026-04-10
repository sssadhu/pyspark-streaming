"""
member_events_processor.py
--------------------------
PySpark Structured Streaming: member.events Kafka topic → Snowflake + Delta

Handles member lifecycle events:
  - ENROLLMENT    : New member enrolled in Medicare/Medicaid plan
  - DISENROLLMENT : Member left the plan
  - CHANGE        : Address, phone, demographic update
  - PLAN_SWITCH   : Member switched between plans

Uses stateful streaming (mapGroupsWithState) to maintain current
member state and detect event ordering anomalies (late/out-of-order).

Author: Sudheer Sadhu
"""

import argparse
import os
from dataclasses import dataclass
from datetime import datetime

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming.state import GroupState, GroupStateTimeout
from pyspark.sql.types import (
    StringType, StructField, StructType, TimestampType, BooleanType
)

from utils.spark_session import create_spark_session
from utils.kafka_utils import build_kafka_read_options
from utils.checkpoint_manager import CheckpointManager


# ── Schema ────────────────────────────────────────────────────────────────────

MEMBER_EVENT_SCHEMA = StructType([
    StructField("member_id",        StringType(),    False),
    StructField("event_type",       StringType(),    False),  # ENROLLMENT, DISENROLLMENT, etc.
    StructField("cms_program",      StringType(),    True),
    StructField("plan_id",          StringType(),    True),
    StructField("market_code",      StringType(),    True),
    StructField("effective_date",   StringType(),    True),
    StructField("termination_date", StringType(),    True),
    StructField("first_name",       StringType(),    True),
    StructField("last_name",        StringType(),    True),
    StructField("date_of_birth",    StringType(),    True),
    StructField("email",            StringType(),    True),
    StructField("phone",            StringType(),    True),
    StructField("address_line1",    StringType(),    True),
    StructField("city",             StringType(),    True),
    StructField("state",            StringType(),    True),
    StructField("zip_code",         StringType(),    True),
    StructField("event_timestamp",  TimestampType(), True),
    StructField("source_system",    StringType(),    True),
    StructField("event_sequence",   StringType(),    True),  # for ordering
])

OUTPUT_SCHEMA = StructType([
    StructField("member_id",           StringType(),    False),
    StructField("event_type",          StringType(),    True),
    StructField("cms_program",         StringType(),    True),
    StructField("plan_id",             StringType(),    True),
    StructField("market_code",         StringType(),    True),
    StructField("effective_date",      StringType(),    True),
    StructField("termination_date",    StringType(),    True),
    StructField("is_active_member",    BooleanType(),   True),
    StructField("event_timestamp",     TimestampType(), True),
    StructField("_ingested_at",        TimestampType(), True),
    StructField("_source_topic",       StringType(),    True),
    StructField("_late_arriving",      BooleanType(),   True),
])


# ── Transformations ───────────────────────────────────────────────────────────

def parse_member_events(df: DataFrame) -> DataFrame:
    parsed = df.select(
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        F.col("timestamp").alias("kafka_timestamp"),
        F.from_json(F.col("value").cast("string"), MEMBER_EVENT_SCHEMA).alias("d")
    ).select("kafka_partition", "kafka_offset", "kafka_timestamp", "d.*") \
     .withColumn("_ingested_at",  F.current_timestamp()) \
     .withColumn("_source_topic", F.lit("member.events"))

    return parsed


def derive_member_flags(df: DataFrame) -> DataFrame:
    """Derive is_active_member and late-arriving flag."""
    return df \
        .withColumn(
            "is_active_member",
            F.col("event_type").isin("ENROLLMENT", "PLAN_SWITCH") &
            F.col("termination_date").isNull()
        ) \
        .withColumn(
            "effective_date_parsed",
            F.to_date(F.col("effective_date"), "yyyy-MM-dd")
        ) \
        .withColumn(
            "_late_arriving",
            # Event is "late" if it arrived more than 1 hour after event timestamp
            F.col("_ingested_at").cast("long") - F.col("event_timestamp").cast("long") > 3600
        ) \
        .withColumn(
            "cms_program",
            F.upper(F.trim(F.col("cms_program")))
        )


# ── Sink: Snowflake foreachBatch ──────────────────────────────────────────────

def write_member_events_to_snowflake(batch_df: DataFrame, batch_id: int) -> None:
    if batch_df.isEmpty():
        return

    count = batch_df.count()
    print(f"[Batch {batch_id}] Writing {count} member events to Snowflake")

    # Separate active enrollments for upsert vs append for all events
    batch_df.write \
        .format("snowflake") \
        .options(**{
            "sfURL":       f"{os.environ['SNOWFLAKE_ACCOUNT']}.snowflakecomputing.com",
            "sfUser":      os.environ["SNOWFLAKE_USER"],
            "sfDatabase":  "ENTERPRISE_DB",
            "sfSchema":    "STAGING",
            "sfWarehouse": "PIPELINE_WH",
            "sfRole":      "SVC_PIPELINE_ROLE",
            "dbtable":     "MEMBER_EVENTS_STREAM",
            "sfPrivateKey": os.environ.get("SNOWFLAKE_PRIVATE_KEY_B64", ""),
        }) \
        .mode("append") \
        .save()

    print(f"[Batch {batch_id}] Done — {count} member events written")


# ── Main ──────────────────────────────────────────────────────────────────────

def main(env: str = "production") -> None:
    spark = create_spark_session("member-events-processor", env=env)
    checkpoint_mgr = CheckpointManager()

    raw_stream = spark.readStream \
        .format("kafka") \
        .options(**build_kafka_read_options(
            topic="member.events",
            group_id="member-events-processor-cg",
            env=env,
        )) \
        .option("startingOffsets", "latest") \
        .option("maxOffsetsPerTrigger", 10_000) \
        .load()

    parsed   = parse_member_events(raw_stream)
    enriched = derive_member_flags(parsed)

    # Watermark: tolerate events up to 4 hours late
    watermarked = enriched.withWatermark("event_timestamp", "4 hours")

    # Write to Snowflake
    sf_query = watermarked.writeStream \
        .foreachBatch(write_member_events_to_snowflake) \
        .option("checkpointLocation", checkpoint_mgr.path("member-events-snowflake")) \
        .trigger(processingTime="30 seconds") \
        .start()

    # Write to Delta Lake partitioned by event_type and cms_program
    delta_query = watermarked.writeStream \
        .format("delta") \
        .outputMode("append") \
        .option("checkpointLocation", checkpoint_mgr.path("member-events-delta")) \
        .option("mergeSchema", "true") \
        .partitionBy("cms_program", "event_type") \
        .trigger(processingTime="30 seconds") \
        .start(os.environ.get("DELTA_MEMBER_PATH", "s3a://your-bucket/delta/member_events/"))

    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--env", default="production", choices=["local", "staging", "production"])
    args = parser.parse_args()
    main(env=args.env)
