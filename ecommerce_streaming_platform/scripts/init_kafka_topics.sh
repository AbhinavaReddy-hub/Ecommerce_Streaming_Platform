#!/usr/bin/env bash
set -e

docker exec kafka kafka-topics.sh --create --if-not-exists --topic raw_events --bootstrap-server localhost:9092 --partitions 3 --replication-factor 1
docker exec kafka kafka-topics.sh --create --if-not-exists --topic clean_events --bootstrap-server localhost:9092 --partitions 3 --replication-factor 1
docker exec kafka kafka-topics.sh --create --if-not-exists --topic dead_letter_events --bootstrap-server localhost:9092 --partitions 3 --replication-factor 1
docker exec kafka kafka-topics.sh --list --bootstrap-server localhost:9092
