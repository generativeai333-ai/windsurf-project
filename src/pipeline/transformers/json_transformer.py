from __future__ import annotations

import json
from typing import Callable

import pandas as pd

from src.pipeline.utils.logging import get_logger

logger = get_logger(__name__)


def csv_to_jsonl(input_csv: str, output_jsonl: str, map_row_fn: Callable[[dict], dict], chunksize: int = 10000) -> str:
    total = 0
    with open(output_jsonl, "w", encoding="utf-8") as out:
        for chunk in pd.read_csv(input_csv, chunksize=chunksize):
            for _, row in chunk.iterrows():
                record = map_row_fn(row.to_dict())
                out.write(json.dumps(record, default=str) + "\n")
                total += 1
            logger.info("Transformed %s rows so far...", total)
    logger.info("Finished transformation, total docs: %s", total)
    return output_jsonl
