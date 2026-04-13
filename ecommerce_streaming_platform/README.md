# Real-Time E-commerce Recommendation and Analytics Platform

A production-style portfolio project that combines Kafka streaming, Python stream processing, Snowflake analytics, and ArangoDB graph recommendations.

## Final architecture

```text
Event Simulator -> Kafka Producer -> raw_events
                                -> Stream Processor
                                   -> dead_letter_events
                                   -> clean_events
                                      -> Snowflake Loader -> SQL analytics
                                      -> ArangoDB Loader  -> Graph recommendations
```

## Why this project stands out
- Shows real-time event-driven design
- Demonstrates Kafka topics, partitions, offsets, and consumer groups
- Separates analytics workload and graph workload cleanly
- Uses schema validation, dead-letter handling, logging, env-based config, and modular services
- Is practical enough to run locally except Snowflake, which remains a cloud warehouse dependency

## Folder structure
- `producer/`: event simulator and Kafka producer
- `processor/`: validation, cleaning, enrichment, dead-letter routing
- `loaders/`: Snowflake and ArangoDB sink consumers
- `config/`: environment-backed settings and logging
- `models/`: Pydantic event schemas and transformation helpers
- `sql/`: DDL and analytics queries
- `data/`: seed product catalog
- `api/`: graph recommendation queries
- `docs/`: architecture notes
- `scripts/`: startup utilities
- `docker/`: local container assets

## Event types
- page_view
- search
- click
- add_to_cart
- purchase
- rating
- review

## Required local services
- Kafka
- Kafka UI
- ArangoDB
- Python 3.11+
- Snowflake account for warehouse loading

## Setup
1. Copy `.env.example` to `.env` and fill credentials.
2. Start Kafka and ArangoDB:
   ```bash
   docker compose up -d
   ```
3. Create Kafka topics:
   ```bash
   bash scripts/init_kafka_topics.sh
   ```
4. Install Python dependencies:
   ```bash
   pip install -r requirements.txt
   ```
5. Start the producer:
   ```bash
   python -m producer.run_producer
   ```
6. Start the stream processor:
   ```bash
   python -m processor.stream_processor
   ```
7. Start the sink consumers:
   ```bash
   python -m loaders.snowflake_loader
   python -m loaders.arangodb_loader
   ```
8. Run Snowflake DDL from `sql/snowflake_ddl.sql`.

## Kafka concepts in this project
- Producer publishes to `raw_events`
- Processor consumer group reads raw stream and writes trusted records to `clean_events`
- Snowflake loader and ArangoDB loader use different consumer groups, so both receive the full clean stream independently
- Keying by `user_id` keeps a user’s event order stable within a partition

## Example recommendation paths
- User -> viewed product -> category -> other products
- User -> purchased product <- other users -> other products
- User -> purchased product -> brand -> other brand products

## Future upgrades
- Flink or Spark Structured Streaming for stateful processing
- dbt gold models on top of Snowflake
- S3 bronze landing storage
- vector embeddings for hybrid recommendation retrieval
- FastAPI recommendation endpoint
