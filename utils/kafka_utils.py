"""
kafka_utils.py
--------------
Kafka connection helpers, Schema Registry integration,
and Avro/JSON deserializer utilities for PySpark streaming jobs.

Author: Sudheer Sadhu
"""

import os
from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def build_kafka_read_options(
    topic: str,
    group_id: str,
    env: str = "production",
    extra_options: dict | None = None,
) -> dict:
    """
    Build Kafka read options dict for spark.readStream.format('kafka').
    Handles Confluent Cloud SASL_SSL auth.
    """
    bootstrap = os.environ["KAFKA_BOOTSTRAP_SERVERS"]
    api_key    = os.environ["KAFKA_API_KEY"]
    api_secret = os.environ["KAFKA_API_SECRET"]

    jaas_config = (
        f"org.apache.kafka.common.security.plain.PlainLoginModule required "
        f'username="{api_key}" password="{api_secret}";'
    )

    options = {
        "kafka.bootstrap.servers":                    bootstrap,
        "kafka.security.protocol":                    "SASL_SSL",
        "kafka.sasl.mechanism":                       "PLAIN",
        "kafka.sasl.jaas.config":                     jaas_config,
        "kafka.ssl.endpoint.identification.algorithm": "https",
        "subscribe":                                  topic,
        "kafka.group.id":                             group_id,
        # Confluent-specific
        "kafka.client.dns.lookup":                    "use_all_dns_ips",
        "kafka.session.timeout.ms":                   "45000",
        "kafka.request.timeout.ms":                   "30000",
    }

    if env == "local":
        # Local dev — override to local Kafka (docker-compose)
        options["kafka.bootstrap.servers"] = "localhost:9092"
        options.pop("kafka.security.protocol", None)
        options.pop("kafka.sasl.mechanism", None)
        options.pop("kafka.sasl.jaas.config", None)
        options.pop("kafka.ssl.endpoint.identification.algorithm", None)

    if extra_options:
        options.update(extra_options)

    return options


def build_kafka_write_options(topic: str, env: str = "production") -> dict:
    """Write options for writeStream.format('kafka')."""
    bootstrap = "localhost:9092" if env == "local" else os.environ["KAFKA_BOOTSTRAP_SERVERS"]
    api_key    = os.environ.get("KAFKA_API_KEY", "")
    api_secret = os.environ.get("KAFKA_API_SECRET", "")

    options = {
        "kafka.bootstrap.servers": bootstrap,
        "topic":                   topic,
    }

    if env != "local":
        jaas = (
            f"org.apache.kafka.common.security.plain.PlainLoginModule required "
            f'username="{api_key}" password="{api_secret}";'
        )
        options.update({
            "kafka.security.protocol":  "SASL_SSL",
            "kafka.sasl.mechanism":     "PLAIN",
            "kafka.sasl.jaas.config":   jaas,
        })

    return options


def get_dlq_writer(df: DataFrame, dlq_topic: str, checkpoint_path: str, env: str = "production"):
    """Route malformed/invalid records to a dead-letter Kafka topic."""
    return df \
        .select(
            F.col("kafka_key").alias("key"),
            F.to_json(F.struct(F.col("*"))).alias("value"),
        ) \
        .writeStream \
        .format("kafka") \
        .options(**build_kafka_write_options(dlq_topic, env=env)) \
        .option("checkpointLocation", checkpoint_path) \
        .trigger(processingTime="30 seconds") \
        .start()


def parse_schema_registry_avro(df: DataFrame, schema_registry_url: str, subject: str) -> DataFrame:
    """
    Deserialize Confluent Schema Registry Avro messages.
    Requires: org.apache.spark:spark-avro + confluent schema registry client.

    The first 5 bytes of Confluent Avro messages are:
      [0x00] [schema_id: 4 bytes]
    Strip them before passing to from_avro().
    """
    from pyspark.sql.avro.functions import from_avro

    # Strip Confluent magic byte + schema ID (5 bytes)
    payload = F.expr("substring(value, 6, length(value) - 5)")

    # Fetch schema from registry (in practice, cache this)
    schema_json = _fetch_schema(schema_registry_url, subject)

    return df.withColumn("avro_data", from_avro(payload, schema_json)) \
             .select("avro_data.*", "partition", "offset", "timestamp")


def _fetch_schema(registry_url: str, subject: str) -> str:
    """Fetch latest Avro schema JSON string from Confluent Schema Registry."""
    import requests
    resp = requests.get(
        f"{registry_url}/subjects/{subject}/versions/latest",
        auth=(
            os.environ.get("SCHEMA_REGISTRY_API_KEY", ""),
            os.environ.get("SCHEMA_REGISTRY_API_SECRET", ""),
        ),
        timeout=10,
    )
    resp.raise_for_status()
    return resp.json()["schema"]
