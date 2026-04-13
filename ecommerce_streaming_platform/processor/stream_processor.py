from __future__ import annotations

import logging
import orjson
from kafka import KafkaConsumer

from config.logging_config import configure_logging
from config.settings import settings
from models.event_models import DeadLetterEvent,to_clean_event,validate_raw_event
from producer.kafka_producer import JsonKafkaProducer


def normalize_payload(payload:dict)->dict:
    normalized={k.strip().lower():v for k,v in payload.items()}
    for field in ["category","brand","device_type","source"]:
        if normalized.get(field) is not None:
            normalized[field]=str(normalized[field]).strip().lower()
    return normalized


def main()->None:
    configure_logging()
    logger=logging.getLogger(__name__)
    consumer=KafkaConsumer(
        settings.kafka_raw_topic,
        bootstrap_servers=settings.kafka_bootstrap_servers,
        group_id=settings.kafka_consumer_group_processor,
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        value_deserializer=lambda v:orjson.loads(v),
    )
    producer=JsonKafkaProducer()
    logger.info("processor consuming topic=%s",settings.kafka_raw_topic)

    for message in consumer:
        payload=normalize_payload(message.value)
        ok,raw_event,error=validate_raw_event(payload)
        if not ok or raw_event is None:
            dlq=DeadLetterEvent(original_event=payload,error_reason=error or "unknown_validation_error")
            producer.send(settings.kafka_dlq_topic,key=str(payload.get("user_id","unknown_user")),value=dlq.model_dump(mode="json"))
            logger.warning("sent invalid event to dlq reason=%s",error)
            continue

        clean_event=to_clean_event(raw_event)
        producer.send(settings.kafka_clean_topic,key=clean_event.user_id,value=clean_event.model_dump(mode="json"))
        logger.info("processed event_id=%s event_type=%s",clean_event.event_id,clean_event.event_type)


if __name__=="__main__":
    main()
