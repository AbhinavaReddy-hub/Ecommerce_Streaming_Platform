from __future__ import annotations

import logging
from typing import Any
import orjson
import snowflake.connector
from kafka import KafkaConsumer

from config.logging_config import configure_logging
from config.settings import settings

logger=logging.getLogger(__name__)

INSERT_SQL="""
INSERT INTO FACT_EVENTS (
    EVENT_ID,EVENT_TYPE,EVENT_TS,EVENT_DATE,EVENT_HOUR,EVENT_MONTH,DAY_OF_WEEK,
    USER_ID,SESSION_ID,PRODUCT_ID,CATEGORY,BRAND,PRICE,CURRENCY,DEVICE_TYPE,SOURCE,
    SEARCH_QUERY,RATING_VALUE,REVIEW_TEXT,REVENUE_AMOUNT,EVENT_WEIGHT,USER_PRODUCT_EDGE,
    USER_CATEGORY_AFFINITY_INCREMENT,PROCESSED_TS
)
SELECT
    %(event_id)s,%(event_type)s,%(event_ts)s,%(event_date)s,%(event_hour)s,%(event_month)s,%(day_of_week)s,
    %(user_id)s,%(session_id)s,%(product_id)s,%(category)s,%(brand)s,%(price)s,%(currency)s,%(device_type)s,%(source)s,
    %(search_query)s,%(rating_value)s,%(review_text)s,%(revenue_amount)s,%(event_weight)s,%(user_product_edge)s,
    %(user_category_affinity_increment)s,%(processed_ts)s
"""


def get_connection():
    return snowflake.connector.connect(
        user=settings.snowflake_user,
        password=settings.snowflake_password,
        account=settings.snowflake_account,
        warehouse=settings.snowflake_warehouse,
        database=settings.snowflake_database,
        schema=settings.snowflake_schema,
        role=settings.snowflake_role,
    )


def main()->None:
    configure_logging()
    consumer=KafkaConsumer(
        settings.kafka_clean_topic,
        bootstrap_servers=settings.kafka_bootstrap_servers,
        group_id=settings.kafka_consumer_group_snowflake,
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        value_deserializer=lambda v:orjson.loads(v),
    )
    conn=get_connection()
    cursor=conn.cursor()
    logger.info("snowflake loader consuming topic=%s",settings.kafka_clean_topic)
    try:
        for message in consumer:
            event:dict[str,Any]=message.value
            cursor.execute(INSERT_SQL,event)
            logger.info("loaded event_id=%s into snowflake",event["event_id"])
    finally:
        cursor.close()
        conn.close()


if __name__=="__main__":
    main()
