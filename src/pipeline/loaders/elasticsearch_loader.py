from __future__ import annotations

import json
from typing import Iterable, Optional

from elasticsearch import Elasticsearch, helpers

from src.pipeline.connectors.elasticsearch import get_es_client
from src.pipeline.utils.logging import get_logger

logger = get_logger(__name__)


def _iter_actions_from_jsonl(path: str, index: str, id_field: Optional[str]):
    with open(path, "r", encoding="utf-8") as f:
        for line in f:
            doc = json.loads(line)
            action = {"_index": index, "_source": doc}
            if id_field and id_field in doc:
                action["_id"] = doc[id_field]
            yield action


def ensure_index(client: Elasticsearch, index: str, mappings: Optional[dict] = None, settings: Optional[dict] = None):
    if not client.indices.exists(index=index):
        body = {}
        if settings:
            body["settings"] = settings
        if mappings:
            body["mappings"] = mappings
        client.indices.create(index=index, **({"settings": settings} if settings else {}), mappings=mappings)
        logger.info("Created index '%s'", index)


def load_jsonl_to_elasticsearch(
    jsonl_path: str,
    index: str,
    conn_id: Optional[str] = None,
    hosts: Optional[list[str]] = None,
    mappings: Optional[dict] = None,
    id_field: Optional[str] = None,
    batch_size: int = 2000,
    refresh: bool = False,
) -> int:
    client = get_es_client(conn_id=conn_id, hosts=hosts)

    ensure_index(client, index=index, mappings=mappings)

    success, _ = helpers.bulk(
        client,
        _iter_actions_from_jsonl(jsonl_path, index=index, id_field=id_field),
        chunk_size=batch_size,
        request_timeout=120,
    )

    if refresh:
        client.indices.refresh(index=index)

    logger.info("Bulk indexed %s documents", success)
    return int(success)
