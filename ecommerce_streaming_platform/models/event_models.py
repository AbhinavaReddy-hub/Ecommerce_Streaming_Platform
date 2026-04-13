from __future__ import annotations

from datetime import datetime, timezone
from typing import Literal, Optional
from pydantic import BaseModel, Field, ValidationError, field_validator

ALLOWED_EVENT_TYPES={"page_view","search","click","add_to_cart","purchase","rating","review"}
ALLOWED_DEVICE_TYPES={"mobile","desktop","tablet"}
ALLOWED_SOURCES={"home","search","ad_campaign","email","recommendation","category_page"}


class RawEvent(BaseModel):
    event_id:str
    event_type:Literal["page_view","search","click","add_to_cart","purchase","rating","review"]
    user_id:str
    session_id:str
    product_id:Optional[str]=None
    category:Optional[str]=None
    brand:Optional[str]=None
    price:Optional[float]=None
    currency:Optional[str]="USD"
    device_type:Literal["mobile","desktop","tablet"]
    source:Literal["home","search","ad_campaign","email","recommendation","category_page"]
    search_query:Optional[str]=None
    rating_value:Optional[int]=None
    review_text:Optional[str]=None
    event_ts:datetime
    ingestion_ts:datetime

    @field_validator("price")
    @classmethod
    def validate_price(cls,v:Optional[float])->Optional[float]:
        if v is not None and v<0:
            raise ValueError("price must be non-negative")
        return v

    @field_validator("rating_value")
    @classmethod
    def validate_rating(cls,v:Optional[int])->Optional[int]:
        if v is not None and not (1<=v<=5):
            raise ValueError("rating_value must be between 1 and 5")
        return v

    @field_validator("product_id")
    @classmethod
    def validate_product_presence(cls,v:Optional[str],info):
        event_type=info.data.get("event_type")
        if event_type in {"page_view","click","add_to_cart","purchase","rating","review"} and not v:
            raise ValueError(f"product_id required for event_type={event_type}")
        return v

    @field_validator("search_query")
    @classmethod
    def validate_search_presence(cls,v:Optional[str],info):
        event_type=info.data.get("event_type")
        if event_type=="search" and not v:
            raise ValueError("search_query required for search event")
        return v

    @field_validator("event_ts","ingestion_ts",mode="before")
    @classmethod
    def parse_iso_dt(cls,v):
        if isinstance(v,datetime):
            return v
        return datetime.fromisoformat(str(v).replace("Z","+00:00"))


class CleanEvent(RawEvent):
    event_date:str
    event_hour:int
    event_month:str
    day_of_week:str
    revenue_amount:float=0.0
    event_weight:int=1
    user_product_edge:str
    user_category_affinity_increment:int=1
    processed_ts:datetime=Field(default_factory=lambda:datetime.now(timezone.utc))


class DeadLetterEvent(BaseModel):
    original_event:dict
    error_reason:str
    processor_ts:datetime=Field(default_factory=lambda:datetime.now(timezone.utc))


def to_clean_event(raw:RawEvent)->CleanEvent:
    revenue=raw.price if raw.event_type=="purchase" and raw.price is not None else 0.0
    weight_map={
        "page_view":1,
        "search":1,
        "click":2,
        "add_to_cart":4,
        "purchase":5,
        "rating":3,
        "review":3,
    }
    dt=raw.event_ts.astimezone(timezone.utc)
    return CleanEvent(
        **raw.model_dump(),
        event_date=dt.date().isoformat(),
        event_hour=dt.hour,
        event_month=dt.strftime("%Y-%m"),
        day_of_week=dt.strftime("%A"),
        revenue_amount=float(revenue),
        event_weight=weight_map[raw.event_type],
        user_product_edge=raw.event_type.upper(),
        user_category_affinity_increment=weight_map[raw.event_type],
    )


def validate_raw_event(payload:dict)->tuple[bool,RawEvent|None,str|None]:
    try:
        return True,RawEvent(**payload),None
    except ValidationError as exc:
        return False,None,str(exc)
