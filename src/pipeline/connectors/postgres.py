from __future__ import annotations

from typing import Optional
from urllib.parse import quote_plus

from sqlalchemy import create_engine

try:
    from airflow.hooks.base import BaseHook
except Exception:  # pragma: no cover
    BaseHook = None  # type: ignore


def _build_sqlalchemy_url(host: str, schema: str, login: str, password: str, port: Optional[int]) -> str:
    user = quote_plus(login or "")
    pwd = quote_plus(password or "")
    host_part = f"{host}:{port}" if port else host
    return f"postgresql+psycopg2://{user}:{pwd}@{host_part}/{schema}"


def get_sqlalchemy_engine(conn_id: Optional[str] = None, conn_uri: Optional[str] = None, **engine_kwargs):
    if conn_uri:
        return create_engine(conn_uri, **engine_kwargs)

    if conn_id and BaseHook:
        c = BaseHook.get_connection(conn_id)
        url = _build_sqlalchemy_url(c.host, c.schema or "postgres", c.login or "", c.password or "", c.port)
        extras = c.extra_dejson or {}
        connect_args = engine_kwargs.pop("connect_args", {})
        if extras.get("sslmode"):
            connect_args["sslmode"] = extras["sslmode"]
        return create_engine(url, connect_args=connect_args, **engine_kwargs)

    raise ValueError("Either conn_uri or conn_id must be provided to create the SQLAlchemy engine.")
