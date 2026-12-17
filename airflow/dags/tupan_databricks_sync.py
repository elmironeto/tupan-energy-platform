"""DAG dedicada sob demanda para sincronizar recortes Silver e rodar dbt no Databricks."""

from __future__ import annotations

from airflow.models import DAG
from airflow.models.param import Param
from airflow.operators.bash import BashOperator
from tupan_common import DEFAULT_DAG_ARGS, DEFAULT_START_DATE, build_container_env

CONTAINER_ENV = build_container_env()

with DAG(
    dag_id="tupan_databricks_sync",
    description="Sincroniza recorte Silver (MinIO) -> Unity Catalog e executa dbt databricks_free.",
    default_args=DEFAULT_DAG_ARGS,
    start_date=DEFAULT_START_DATE,
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["tupan", "databricks", "phase-4"],
    params={
        "data_mode": Param(
            default="real",
            type="string",
            enum=["real", "synthetic"],
            description="Camada de origem no MinIO (real ou synthetic).",
        ),
        "year_month": Param(
            default="2024-01",
            type="string",
            description="Recorte temporal YYYY-MM para séries horárias ONS/INMET.",
        ),
    },
) as dag:
    sync_silver_unity_catalog = BashOperator(
        task_id="sync_silver_unity_catalog",
        env=CONTAINER_ENV,
        bash_command=(
            "tupan-transform databricks-sync "
            "--mode {{ params.data_mode }} "
            "{% if params.year_month %}--year-month {{ params.year_month }}{% endif %}"
        ),
    )

    build_gold_databricks_warehouse = BashOperator(
        task_id="build_gold_databricks_warehouse",
        env=CONTAINER_ENV,
        bash_command=(
            "cd /app && "
            "cp -n /app/dbt/profiles.yml.example /app/dbt/profiles.yml && "
            "/opt/airflow/.venv-databricks/bin/dbt build "
            "--project-dir /app/dbt --profiles-dir /app/dbt "
            "--target databricks_free "
            "--vars '{\"tupan_data_mode\": \"{{ params.data_mode }}\"}'"
        ),
    )

    sync_silver_unity_catalog >> build_gold_databricks_warehouse
