from __future__ import annotations

import logging

from config.logging_config import configure_logging
from config.settings import settings
from producer.event_generator import EventGenerator
from producer.kafka_producer import JsonKafkaProducer


def main()->None:
    configure_logging()
    logger=logging.getLogger(__name__)
    generator=EventGenerator()
    producer=JsonKafkaProducer()
    logger.info("starting producer on topic=%s",settings.kafka_raw_topic)
    try:
        for event in generator.stream():
            key=event.get("user_id","unknown_user")
            producer.send(settings.kafka_raw_topic,key=key,value=event)
    except KeyboardInterrupt:
        logger.info("producer interrupted")
    finally:
        producer.flush()


if __name__=="__main__":
    main()
