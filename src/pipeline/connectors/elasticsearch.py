from __future__ import annotations

from typing import Optional

from elasticsearch import Elasticsearch

try:
    from airflow.hooks.base import BaseHook
except Exception:  # pragma: no cover
    BaseHook = None  # type: ignore


def get_es_client(conn_id: Optional[str] = None, hosts: Optional[list[str]] = None, verify_certs: bool = True, **kwargs) -> Elasticsearch:
    if hosts:
        return Elasticsearch(hosts=hosts, verify_certs=verify_certs, **kwargs)

    if conn_id and BaseHook:
        c = BaseHook.get_connection(conn_id)
        scheme = c.schema or "http"
        host = c.host
        port = c.port or (443 if scheme == "https" else 80)
        http_auth = None
        if c.login and c.password:
            http_auth = (c.login, c.password)
        extras = c.extra_dejson or {}
        verify = extras.get("verify_certs", verify_certs)
        return Elasticsearch(
            hosts=[{"host": host, "port": port, "scheme": scheme}],
            basic_auth=http_auth,
            verify_certs=verify,
            **kwargs,
        )

    raise ValueError("Provide either conn_id or hosts to create Elasticsearch client.")
