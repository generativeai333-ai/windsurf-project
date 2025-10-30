from __future__ import annotations

import json
from pathlib import Path
from datetime import datetime, timedelta

from airflow import DAG
from airflow.models import Variable
from airflow.operators.python import PythonOperator
from airflow.utils.task_group import TaskGroup

# ETL library
from src.pipeline.extractors.postgres_extractor import extract_to_csv
from src.pipeline.transformers.json_transformer import csv_to_jsonl
from src.pipeline.loaders.elasticsearch_loader import load_jsonl_to_elasticsearch
from src.pipeline.utils.logging import get_logger

logger = get_logger(__name__)

DAG_ID = "postgres_to_elasticsearch"
DEFAULT_INDEX = "customers"

BASE_DIR = Path(__file__).resolve().parents[1]
DATA_DIR = BASE_DIR / "data"
EXTRACT_DIR = DATA_DIR / "extracted"
TRANSFORM_DIR = DATA_DIR / "transformed"


def ensure_dirs(ds: str, **_):
    (EXTRACT_DIR / ds).mkdir(parents=True, exist_ok=True)
    (TRANSFORM_DIR / ds).mkdir(parents=True, exist_ok=True)


def extract_task(ds: str, **_):
    ensure_dirs(ds)
    sql = Variable.get("SRC_SQL", default_var=None)
    output_csv = EXTRACT_DIR / ds / "extract.csv"
    path = extract_to_csv(
        output_path=str(output_csv),
        table="public.customers",
        sql=sql,
        conn_id="postgres_src",
        chunksize=10000,
    )
    logger.info("Extracted CSV at %s", path)
    return str(path)


def transform_task(ds: str, ti, **_):
    from src.pipeline.schemas.mapping import map_row

    input_csv = ti.xcom_pull(task_ids="extract")
    output_jsonl = TRANSFORM_DIR / ds / "data.jsonl"

    csv_to_jsonl(
        input_csv=input_csv,
        output_jsonl=str(output_jsonl),
        map_row_fn=map_row,
        chunksize=10000,
    )
    logger.info("Transformed JSONL at %s", output_jsonl)
    return str(output_jsonl)


def load_task(ti, **_):
    jsonl_path = ti.xcom_pull(task_ids="transform")
    index = Variable.get("ES_INDEX", default_var=DEFAULT_INDEX)
    mappings = Variable.get("ES_MAPPINGS", default_var=None)
    mappings = json.loads(mappings) if mappings else None

    total = load_jsonl_to_elasticsearch(
        jsonl_path=jsonl_path,
        index=index,
        conn_id="es_dest",
        mappings=mappings,
        id_field="id",
        refresh=False,
        batch_size=2000,
    )
    logger.info("Indexed %s docs into index '%s'", total, index)


with DAG(
    dag_id=DAG_ID,
    schedule_interval="@daily",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "data-eng",
        "retries": 2,
        "retry_delay": timedelta(minutes=5),
    },
    tags=["postgres", "elasticsearch", "etl"],
) as dag:

    extract = PythonOperator(
        task_id="extract",
        python_callable=extract_task,
    )

    transform = PythonOperator(
        task_id="transform",
        python_callable=transform_task,
    )

    load = PythonOperator(
        task_id="load",
        python_callable=load_task,
    )

    extract >> transform >> load
