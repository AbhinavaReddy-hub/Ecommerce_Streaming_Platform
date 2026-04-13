# Architecture Overview

## Domain
Real-time e-commerce recommendation and analytics platform.

## Data Flow
1. `producer/event_generator.py` simulates user behavior.
2. `producer/run_producer.py` publishes raw JSON events to Kafka topic `raw_events` keyed by `user_id`.
3. `processor/stream_processor.py` validates, cleans, enriches, and republishes trusted events to `clean_events`.
4. Invalid events go to `dead_letter_events` with error metadata.
5. `loaders/snowflake_loader.py` consumes `clean_events` and writes fact rows into Snowflake.
6. `loaders/arangodb_loader.py` consumes `clean_events` and builds graph vertices and edges in ArangoDB.
7. `api/recommendation_queries.py` runs multi-hop AQL traversals for recommendations.

## Why Kafka sits in the middle
Kafka decouples event production from downstream processing. The producer does not know Snowflake or ArangoDB. Each sink independently consumes the clean topic with its own consumer group.

## Bronze/Silver/Gold mapping
- Bronze: `raw_events`
- Silver: `clean_events`
- Gold: Snowflake analytics tables and ArangoDB recommendation graph

## Warehouse vs Graph split
- Snowflake: aggregate analytics, DAU, revenue, conversion funnel, source performance
- ArangoDB: traversals, user-product-category-brand relationships, graph-based recommendations
