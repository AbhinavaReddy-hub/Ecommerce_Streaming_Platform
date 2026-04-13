from __future__ import annotations

from arango import ArangoClient
from config.settings import settings


def get_db():
    client=ArangoClient(hosts=settings.arango_host)
    return client.db(settings.arango_db,username=settings.arango_username,password=settings.arango_password)


USER_CATEGORY_RECO_QUERY="""
FOR p,e,v IN 1..3 OUTBOUND CONCAT('users/',@user_id) GRAPH @graph_name
    OPTIONS { bfs: true, uniqueVertices: 'global' }
    FILTER IS_SAME_COLLECTION('products',v)
    FILTER NOT EXISTS(
        FOR purchased IN PURCHASED
            FILTER purchased._from==CONCAT('users/',@user_id) AND purchased._to==v._id
            RETURN 1
    )
    COLLECT product=v.product_id WITH COUNT INTO score
    SORT score DESC
    LIMIT 5
    RETURN {product_id:product,score:score}
"""

SIMILAR_USERS_RECO_QUERY="""
LET purchased=(
    FOR e IN PURCHASED
        FILTER e._from==CONCAT('users/',@user_id)
        RETURN e._to
)
FOR other IN users
    FILTER other._key!=@user_id
    LET overlap=(
        FOR e IN PURCHASED
            FILTER e._from==other._id AND e._to IN purchased
            RETURN 1
    )
    FILTER LENGTH(overlap)>0
    FOR e IN PURCHASED
        FILTER e._from==other._id AND e._to NOT IN purchased
        COLLECT product=e._to WITH COUNT INTO score
        SORT score DESC
        LIMIT 5
        RETURN {product_id:PARSE_IDENTIFIER(product).key,score:score}
"""

BRAND_RECO_QUERY="""
FOR purchased IN PURCHASED
    FILTER purchased._from==CONCAT('users/',@user_id)
    FOR brandEdge IN OUTBOUND purchased._to OF_BRAND
        FOR productEdge IN INBOUND brandEdge._to OF_BRAND
            FILTER productEdge._from!=purchased._to
            RETURN DISTINCT PARSE_IDENTIFIER(productEdge._from).key
"""


def run_recommendation(query:str,bind_vars:dict):
    db=get_db()
    cursor=db.aql.execute(query,bind_vars=bind_vars)
    return list(cursor)
