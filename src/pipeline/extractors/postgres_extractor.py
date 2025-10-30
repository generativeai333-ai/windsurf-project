from __future__ import annotations

from pathlib import Path
from typing import Optional

import pandas as pd
from sqlalchemy.engine import Engine

from src.pipeline.connectors.postgres import get_sqlalchemy_engine
from src.pipeline.utils.logging import get_logger

logger = get_logger(__name__)


def extract_to_csv(
    output_path: str,
    table: Optional[str] = None,
    sql: Optional[str] = None,
    conn_id: Optional[str] = None,
    conn_uri: Optional[str] = None,
    chunksize: int = 10000,
) -> str:
    if not (table or sql):
        raise ValueError("Provide either a table or sql for extraction")

    Path(output_path).parent.mkdir(parents=True, exist_ok=True)

    engine: Engine = get_sqlalchemy_engine(conn_id=conn_id, conn_uri=conn_uri)

    mode = "w"
    header = True
    total = 0

    if sql is None:
        sql = f"SELECT * FROM {table}"

    for chunk in pd.read_sql_query(sql, engine, chunksize=chunksize):
        chunk.to_csv(output_path, mode=mode, header=header, index=False)
        mode = "a"
        header = False
        total += len(chunk)
        logger.info("Extracted %s rows so far...", total)

    logger.info("Finished extraction, total rows: %s", total)
    return output_path
