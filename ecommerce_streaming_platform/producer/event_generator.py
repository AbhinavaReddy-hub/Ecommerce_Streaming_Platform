from __future__ import annotations

import random
import time
from datetime import datetime, timezone
from uuid import uuid4
from faker import Faker

from config.settings import settings
from data.catalog import PRODUCT_CATALOG,SOURCES,DEVICES

fake=Faker()

USER_POOL=[f"u_{i:04d}" for i in range(1,201)]


class EventGenerator:
    def __init__(self)->None:
        self.event_types=["page_view","search","click","add_to_cart","purchase","rating","review"]
        self.event_weights=[35,12,22,14,8,5,4]

    def _base_event(self)->dict:
        product=random.choice(PRODUCT_CATALOG)
        event_type=random.choices(self.event_types,weights=self.event_weights,k=1)[0]
        now=datetime.now(timezone.utc)
        event={
            "event_id":f"evt_{uuid4().hex[:16]}",
            "event_type":event_type,
            "user_id":random.choice(USER_POOL),
            "session_id":f"sess_{uuid4().hex[:12]}",
            "product_id":product["product_id"],
            "category":product["category"],
            "brand":product["brand"],
            "price":product["price"] if event_type in {"add_to_cart","purchase"} else None,
            "currency":settings.default_currency,
            "device_type":random.choice(DEVICES),
            "source":random.choice(SOURCES),
            "search_query":None,
            "rating_value":None,
            "review_text":None,
            "event_ts":now.isoformat().replace("+00:00","Z"),
            "ingestion_ts":now.isoformat().replace("+00:00","Z"),
        }
        if event_type=="search":
            event["product_id"]=None
            event["search_query"]=random.choice([
                "wireless headphones","running shoes","air fryer","vitamin c serum","denim jacket"
            ])
        if event_type=="rating":
            event["rating_value"]=random.randint(1,5)
        if event_type=="review":
            event["review_text"]=random.choice([
                "Great value for money",
                "Delivery was quick and product quality is solid",
                "Packaging could be better but performance is excellent",
            ])
        return event

    def _inject_fault(self,event:dict)->dict:
        faulty=random.choice([
            "missing_user_id","bad_event_type","negative_price","bad_timestamp","missing_product_id"
        ])
        if faulty=="missing_user_id":
            event.pop("user_id",None)
        elif faulty=="bad_event_type":
            event["event_type"]="unknown_action"
        elif faulty=="negative_price":
            event["price"]=-99.0
        elif faulty=="bad_timestamp":
            event["event_ts"]="2026-99-99"
        elif faulty=="missing_product_id" and event.get("event_type")!="search":
            event["product_id"]=None
        return event

    def next_event(self)->dict:
        event=self._base_event()
        if random.randint(1,100)<=settings.faulty_record_percent:
            return self._inject_fault(event)
        return event

    def stream(self):
        while True:
            yield self.next_event()
            time.sleep(max(0.01,1/settings.event_rate_per_sec))
