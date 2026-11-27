#!/usr/bin/env bash
set -euo pipefail
python /opt/airflow/crear_bd.py
airflow db migrate
airflow dags list-import-errors
airflow dags test secop_pipeline
