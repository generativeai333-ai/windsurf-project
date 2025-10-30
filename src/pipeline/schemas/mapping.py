from __future__ import annotations

from datetime import datetime
from typing import Dict, Any


# Example mapping: rename/normalize fields into a canonical JSON schema
# Adjust based on your actual source schema

def map_row(row: Dict[str, Any]) -> Dict[str, Any]:
    return {
        "id": row.get("id") or row.get("customer_id"),
        "name": row.get("name") or row.get("full_name"),
        "email": row.get("email"),
        "created_at": _to_iso(row.get("created_at")),
        "updated_at": _to_iso(row.get("updated_at")),
        "address": {
            "city": row.get("city"),
            "state": row.get("state"),
            "country": row.get("country"),
        },
        "tags": _split(row.get("tags")),
        "_meta": {
            "source": "postgres",
            "version": 1,
        },
    }


def _to_iso(v):
    if not v:
        return None
    try:
        if isinstance(v, str):
            # Attempt common formats
            for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d", "%m/%d/%Y %H:%M:%S"):
                try:
                    return datetime.strptime(v, fmt).isoformat()
                except Exception:
                    pass
            return v  # already ISO or unknown format
        return v.isoformat()
    except Exception:
        return str(v)


def _split(v):
    if not v:
        return []
    if isinstance(v, list):
        return v
    return [t.strip() for t in str(v).split(",") if t.strip()]
