# Interview Talking Points

## Why Kafka?
Kafka is the event backbone. It decouples producers from consumers, supports replay, and lets multiple downstream systems consume the same clean stream independently.

## Why separate raw and clean topics?
`raw_events` preserves source truth and supports replay. `clean_events` becomes the validated canonical stream for downstream systems. This is bronze/silver style thinking.

## Why Snowflake and ArangoDB together?
Snowflake handles aggregate SQL analytics. ArangoDB handles relationship traversal and recommendation queries. They solve different workloads, so using both is intentional rather than redundant.

## What makes the processor production-style?
Schema validation, field normalization, derived attributes, dead-letter flow, and service-level logging.

## How would you extend this on AWS?
- Kafka -> Amazon MSK
- local files / future bronze -> S3
- processor -> ECS/Fargate, Lambda, or Flink on Kinesis Data Analytics
- Snowflake remains warehouse, or S3 + Athena/Redshift as alternate path
- ArangoDB -> managed deployment or Neptune if graph engine changes
