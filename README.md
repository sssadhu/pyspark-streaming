# PySpark Streaming

Production-grade PySpark Structured Streaming pipelines consuming from Confluent Kafka,
applying real-time transformations, and writing to Snowflake, Delta Lake, and S3.

Built for healthcare and fintech event-driven architectures.

## Stack

| Layer | Technology |
|-------|-----------|
| Message Bus | Confluent Kafka (Cloud) + Schema Registry |
| Stream Processing | PySpark Structured Streaming (Spark 3.4+) |
| Sink | Snowflake, Delta Lake (S3), Kafka (enriched topics) |
| Orchestration | Airflow / Kubernetes CronJob |
| Containerization | Docker + docker-compose |
| Testing | pytest + pyspark local mode |

## Pipelines

```
pyspark-streaming/
├── jobs/
│   ├── claims_stream_processor.py     # Claims events → Snowflake + Delta
│   ├── member_events_processor.py     # Member enrollment/change events
│   ├── kafka_to_delta.py              # Generic Kafka → Delta Lake sink
│   └── stream_enrichment_job.py       # Enrich stream with reference joins
├── utils/
│   ├── spark_session.py               # SparkSession factory + config
│   ├── kafka_utils.py                 # Schema Registry, deserializers
│   ├── snowflake_sink.py              # Snowflake foreachBatch writer
│   └── checkpoint_manager.py         # Checkpoint path management
├── config/
│   └── streaming_config.yaml          # All job configs
├── tests/
│   ├── test_transformations.py        # Unit tests with local Spark
│   └── test_kafka_utils.py
├── docker/
│   ├── Dockerfile
│   └── docker-compose.yml             # Local Kafka + Spark dev environment
└── docs/
    └── streaming_architecture.md
```

## Architecture

```
Confluent Kafka (Cloud)
    │
    ├── topic: claims.raw          ──► Claims Stream Processor
    ├── topic: member.events       ──► Member Events Processor
    └── topic: provider.updates    ──► Enrichment Job
              │
              ▼
    PySpark Structured Streaming
    (Micro-batch: 30s trigger / Continuous)
              │
    ┌─────────┴──────────┐
    │                    │
    ▼                    ▼
Snowflake           Delta Lake (S3)
(STAGING layer)     (Raw + enriched)
    │
    ▼
DBT Transformations
```

## Quick Start

```bash
# Local dev with Docker
docker-compose -f docker/docker-compose.yml up -d

# Run a job locally
spark-submit \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.0 \
  jobs/claims_stream_processor.py \
  --env local

# Run tests
pytest tests/ -v

# Submit to cluster
spark-submit \
  --master k8s://https://your-k8s-cluster \
  --conf spark.executor.instances=4 \
  jobs/claims_stream_processor.py \
  --env production
```

## Checkpointing

All jobs use Spark checkpointing for exactly-once semantics.
Checkpoint locations are managed per job in S3:
```
s3://your-bucket/checkpoints/
  ├── claims-stream/
  ├── member-events/
  └── stream-enrichment/
```

## Key Patterns

- **Micro-batch** (30s trigger) for near-real-time with Snowflake sink
- **Continuous** mode for sub-second latency to Delta Lake
- **foreachBatch** for Snowflake writes (bulk copy via stage)
- **Schema Registry** integration for Avro deserialization
- **Watermarking** for late-arriving event handling
- **Dead-letter** stream for malformed messages
