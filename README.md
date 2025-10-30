# PostgreSQL → Elasticsearch Data Pipeline (Airflow)

This repo provides a clean, modular ETL pipeline orchestrated by Airflow:

- Extract from PostgreSQL (SQLAlchemy + pandas)
- Transform to normalized JSON
- Load/index into Elasticsearch (bulk API)
- Orchestrated by Airflow DAG with retries and XCom path passing

## Structure

- `dags/postgres_to_elasticsearch_dag.py` — Airflow DAG
- `src/pipeline/` — modular ETL library
  - `connectors/` — clients for Postgres and Elasticsearch
  - `extractors/` — Postgres extract to CSV
  - `transformers/` — CSV → JSONL transform
  - `loaders/` — Elasticsearch bulk load and index management
  - `schemas/` — example schema mapping
  - `utils/` — logging utilities

## Prerequisites

- Python 3.10+
- Airflow 2.9+
- Running PostgreSQL source and Elasticsearch destination

## Install

```bash
pip install -r requirements.txt
```

Airflow is typically installed/managed separately in production; versions here are pinned for local use.

## Airflow Connections

Create two connections in the Airflow UI or CLI:

- Conn Id: `postgres_src`  Type: Postgres
  - Host, Schema, Login, Password, Port
  - Extra (optional): `{ "sslmode": "require" }`
- Conn Id: `es_dest`  Type: HTTP
  - Host: your-es-host, schema: http/https, port
  - Login/Password if using basic auth

## Configurable Variables (optional)

- Variable `SRC_SQL` — custom SQL to extract
- Variable `ES_INDEX` — destination index (default: `customers`)
- Variable `ES_MAPPINGS` — JSON for index mappings

## Run the DAG

- Place this repo in your Airflow `dags_folder` or add it to `PYTHONPATH`.
- Enable DAG `postgres_to_elasticsearch` in Airflow UI.

Artifacts are written under `data/`:
- `data/extracted/<ds>/extract.csv`
- `data/transformed/<ds>/data.jsonl`

## Security

- Use Airflow Connections (encrypted at rest) — credentials are not stored in code.
- Prefer TLS for Postgres and Elasticsearch.
- Sensitive values are not logged; Airflow log masking is supported.

## Testing locally (without Airflow)

You can import modules from `src/pipeline` and call them directly with connection URIs.
