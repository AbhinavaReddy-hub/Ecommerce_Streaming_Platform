from __future__ import annotations

import logging
import orjson
from kafka import KafkaConsumer
from arango import ArangoClient

from config.logging_config import configure_logging
from config.settings import settings

logger=logging.getLogger(__name__)


class ArangoGraphLoader:
    def __init__(self)->None:
        client=ArangoClient(hosts=settings.arango_host)
        sys_db=client.db("_system",username=settings.arango_username,password=settings.arango_password)
        if not sys_db.has_database(settings.arango_db):
            sys_db.create_database(settings.arango_db)
        self.db=client.db(settings.arango_db,username=settings.arango_username,password=settings.arango_password)
        self._ensure_schema()

    def _ensure_collection(self,name:str,edge:bool=False)->None:
        if not self.db.has_collection(name):
            self.db.create_collection(name,edge=edge)

    def _ensure_schema(self)->None:
        for name in ["users","products","categories","brands"]:
            self._ensure_collection(name)
        for edge in ["VIEWED","CLICKED","ADDED_TO_CART","PURCHASED","RATED","REVIEWED","BELONGS_TO","OF_BRAND","INTERESTED_IN"]:
            self._ensure_collection(edge,edge=True)
        if not self.db.has_graph(settings.arango_graph_name):
            graph=self.db.create_graph(settings.arango_graph_name)
            graph.create_edge_definition(
                edge_collection='VIEWED',
                from_vertex_collections=['users'],
                to_vertex_collections=['products']
            )
            graph.create_edge_definition(
                edge_collection='CLICKED',
                from_vertex_collections=['users'],
                to_vertex_collections=['products']
            )
            graph.create_edge_definition(
                edge_collection='ADDED_TO_CART',
                from_vertex_collections=['users'],
                to_vertex_collections=['products']
            )
            graph.create_edge_definition(
                edge_collection='PURCHASED',
                from_vertex_collections=['users'],
                to_vertex_collections=['products']
            )
            graph.create_edge_definition(
                edge_collection='RATED',
                from_vertex_collections=['users'],
                to_vertex_collections=['products']
            )
            graph.create_edge_definition(
                edge_collection='REVIEWED',
                from_vertex_collections=['users'],
                to_vertex_collections=['products']
            )
            graph.create_edge_definition(
                edge_collection='BELONGS_TO',
                from_vertex_collections=['products'],
                to_vertex_collections=['categories']
            )
            graph.create_edge_definition(
                edge_collection='OF_BRAND',
                from_vertex_collections=['products'],
                to_vertex_collections=['brands']
            )
            graph.create_edge_definition(
                edge_collection='INTERESTED_IN',
                from_vertex_collections=['users'],
                to_vertex_collections=['categories']
            )

    def upsert_doc(self,collection:str,key:str,doc:dict)->None:
        col=self.db.collection(collection)
        body={"_key":key,**doc}
        if col.has(key):
            col.update_match({"_key":key},body)
        else:
            col.insert(body)

    def upsert_edge(self,collection:str,from_id:str,to_id:str,body:dict)->None:
        col=self.db.collection(collection)
        key=f"{from_id.replace('/','_')}__{to_id.replace('/','_')}"
        edge={"_key":key,"_from":from_id,"_to":to_id,**body}
        if col.has(key):
            col.update_match({"_key":key},edge)
        else:
            col.insert(edge)

    def ingest(self,event:dict)->None:
        user_key=event["user_id"]
        product_key=event.get("product_id")
        category_key=event.get("category") or "unknown"
        brand_key=event.get("brand") or "unknown"

        self.upsert_doc("users",user_key,{"user_id":user_key})
        if product_key:
            self.upsert_doc("products",product_key,{
                "product_id":product_key,
                "category":category_key,
                "brand":brand_key,
                "price":event.get("price"),
            })
            self.upsert_doc("categories",category_key,{"category_name":category_key})
            self.upsert_doc("brands",brand_key,{"brand_name":brand_key})
            self.upsert_edge("BELONGS_TO",f"products/{product_key}",f"categories/{category_key}",{"updated_from_event":event["event_id"]})
            self.upsert_edge("OF_BRAND",f"products/{product_key}",f"brands/{brand_key}",{"updated_from_event":event["event_id"]})

        edge_map={
            "page_view":"VIEWED",
            "click":"CLICKED",
            "add_to_cart":"ADDED_TO_CART",
            "purchase":"PURCHASED",
            "rating":"RATED",
            "review":"REVIEWED",
        }
        edge_collection=edge_map.get(event["event_type"])
        if edge_collection and product_key:
            self.upsert_edge(edge_collection,f"users/{user_key}",f"products/{product_key}",{
                "event_id":event["event_id"],
                "event_ts":event["event_ts"],
                "weight":event.get("event_weight",1),
                "source":event.get("source"),
            })
            self.upsert_edge("INTERESTED_IN",f"users/{user_key}",f"categories/{category_key}",{
                "last_event_id":event["event_id"],
                "score_increment":event.get("user_category_affinity_increment",1),
            })


def main()->None:
    configure_logging()
    consumer=KafkaConsumer(
        settings.kafka_clean_topic,
        bootstrap_servers=settings.kafka_bootstrap_servers,
        group_id=settings.kafka_consumer_group_arango,
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        value_deserializer=lambda v:orjson.loads(v),
    )
    loader=ArangoGraphLoader()
    logger.info("arangodb loader consuming topic=%s",settings.kafka_clean_topic)
    for message in consumer:
        event=message.value
        loader.ingest(event)
        logger.info("loaded event_id=%s into arangodb",event["event_id"])


if __name__=="__main__":
    main()
