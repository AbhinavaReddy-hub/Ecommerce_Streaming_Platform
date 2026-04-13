from __future__ import annotations

import logging
import orjson
from kafka import KafkaProducer
from tenacity import retry,stop_after_attempt,wait_exponential

from config.settings import settings

logger=logging.getLogger(__name__)


class JsonKafkaProducer:
    def __init__(self)->None:
        self.producer=KafkaProducer(
            bootstrap_servers=settings.kafka_bootstrap_servers,
            key_serializer=lambda k:k.encode("utf-8"),
            value_serializer=lambda v:orjson.dumps(v),
            acks="all",
            retries=5,
        )

    @retry(stop=stop_after_attempt(3),wait=wait_exponential(multiplier=1,min=1,max=8))
    def send(self,topic:str,key:str,value:dict)->None:
        future=self.producer.send(topic,key=key,value=value)
        record_metadata=future.get(timeout=10)
        logger.info(
            "sent topic=%s partition=%s offset=%s key=%s",
            record_metadata.topic,
            record_metadata.partition,
            record_metadata.offset,
            key,
        )

    def flush(self)->None:
        self.producer.flush()
