from __future__ import annotations

import os
from dataclasses import dataclass
from dotenv import load_dotenv

load_dotenv()


@dataclass(frozen=True)
class Settings:
    kafka_bootstrap_servers:str=os.getenv("KAFKA_BOOTSTRAP_SERVERS","localhost:9092")
    kafka_raw_topic:str=os.getenv("KAFKA_RAW_TOPIC","raw_events")
    kafka_clean_topic:str=os.getenv("KAFKA_CLEAN_TOPIC","clean_events")
    kafka_dlq_topic:str=os.getenv("KAFKA_DLQ_TOPIC","dead_letter_events")
    kafka_consumer_group_processor:str=os.getenv("KAFKA_CONSUMER_GROUP_PROCESSOR","processor-group")
    kafka_consumer_group_snowflake:str=os.getenv("KAFKA_CONSUMER_GROUP_SNOWFLAKE","snowflake-loader-group")
    kafka_consumer_group_arango:str=os.getenv("KAFKA_CONSUMER_GROUP_ARANGO","arangodb-loader-group")

    event_rate_per_sec:float=float(os.getenv("EVENT_RATE_PER_SEC","2"))
    faulty_record_percent:int=int(os.getenv("FAULTY_RECORD_PERCENT","8"))
    default_currency:str=os.getenv("DEFAULT_CURRENCY","USD")

    arango_host:str=os.getenv("ARANGO_HOST","http://localhost:8529")
    arango_db:str=os.getenv("ARANGO_DB","ecommerce_graph")
    arango_username:str=os.getenv("ARANGO_USERNAME","root")
    arango_password:str=os.getenv("ARANGO_PASSWORD","openSesame")
    arango_graph_name:str=os.getenv("ARANGO_GRAPH_NAME","ecommerce_reco_graph")

    snowflake_user:str=os.getenv("SNOWFLAKE_USER","")
    snowflake_password:str=os.getenv("SNOWFLAKE_PASSWORD","")
    snowflake_account:str=os.getenv("SNOWFLAKE_ACCOUNT","")
    snowflake_warehouse:str=os.getenv("SNOWFLAKE_WAREHOUSE","COMPUTE_WH")
    snowflake_database:str=os.getenv("SNOWFLAKE_DATABASE","ECOMMERCE_DB")
    snowflake_schema:str=os.getenv("SNOWFLAKE_SCHEMA","RAW_EVENTS")
    snowflake_role:str=os.getenv("SNOWFLAKE_ROLE","ACCOUNTADMIN")

    log_level:str=os.getenv("LOG_LEVEL","INFO")


settings=Settings()
