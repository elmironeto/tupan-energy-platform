"""DAG principal E2E do TUPAN: Ingestão Bronze -> Silver -> Gold DuckDB -> Databricks."""

from __future__ import annotations

from typing import Any

from airflow.models import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import ShortCircuitOperator
from airflow.utils.task_group import TaskGroup
from tupan_common import (
    DEFAULT_DAG_ARGS,
    DEFAULT_START_DATE,
    build_container_env,
    build_medallion_params,
)


def _should_sync_databricks(**context: Any) -> bool:
    params = context.get("params") or {}
    return bool(params.get("enable_databricks_sync", False))


CONTAINER_ENV = build_container_env()

with DAG(
    dag_id="tupan_medallion_e2e",
    description="Pipeline Medallion completo (ONS, ANEEL, INMET) com DuckDB e dbt multi-target.",
    default_args=DEFAULT_DAG_ARGS,
    start_date=DEFAULT_START_DATE,
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    tags=["tupan", "medallion", "phase-4"],
    params=build_medallion_params(),
) as dag:
    preflight_check = BashOperator(
        task_id="preflight_check",
        env=CONTAINER_ENV,
        bash_command=(
            "python -c \""
            "import psycopg, boto3; "
            "from botocore.client import Config; "
            "from tupan.common.config import get_settings; "
            "from tupan.common.storage import ObjectStorageClient; "
            "s = get_settings(); "
            "dsn = f'postgresql://{s.POSTGRES_USER}:{s.POSTGRES_PASSWORD}@{s.POSTGRES_HOST}:{s.POSTGRES_PORT}/{s.POSTGRES_DB}'; "
            "conn = psycopg.connect(dsn); "
            "cur = conn.execute('SELECT 1'); "
            "assert cur.fetchone() == (1,); "
            "conn.close(); "
            "st = ObjectStorageClient(s); "
            "s3 = getattr(st, '_client', getattr(st, 'client', None)); "
            "buckets = [b['Name'] for b in s3.list_buckets().get('Buckets', [])] if s3 else []; "
            "print(f'[OK] Preflight validado: PG={s.POSTGRES_HOST}, MinIO={s.MINIO_ENDPOINT_URL}, buckets={buckets}')\""
            # "access_key = getattr(s, 'MINIO_ACCESS_KEY', getattr(s, 'MINIO_ROOT_USER', '')); "
            # "secret_key = getattr(s, 'MINIO_SECRET_KEY', getattr(s, 'MINIO_ROOT_PASSWORD', '')); "
            # "s3 = boto3.client("
            # "'s3', "
            # "endpoint_url=str(s.MINIO_ENDPOINT_URL), "
            # "aws_access_key_id=access_key, "
            # "aws_secret_access_key=secret_key, "
            # "config=Config(signature_version='s3v4'), "
            # "region_name='us-east-1'"
            # "); "
            # "buckets = [b['Name'] for b in s3.list_buckets().get('Buckets', [])]; "
            # "print(f'[OK] Preflight validado: PG={s.POSTGRES_HOST}, MinIO={s.MINIO_ENDPOINT_URL}, buckets={buckets}')\""
        ),
    )

    ingest_datasets = [
        ("ons", "geracao_usina", "{{ params.year_month or ds[:7] }}"),
        ("ons", "fator_capacidade", "{{ params.year_month or ds[:7] }}"),
        ("aneel", "siga", "{{ ds }}"),
        ("inmet", "stations", "{{ (params.year_month or ds)[:4] }}"),
        ("inmet", "observations", "{{ (params.year_month or ds)[:4] }}"),
        #("ons", "geracao_usina"),
        #("ons", "fator_capacidade"),
        #("aneel", "siga"),
        #("inmet", "stations"),
        #("inmet", "observations"),
    ]

    with TaskGroup(group_id="ingest_bronze") as ingest_bronze:
        for source, dataset, partition_expr in ingest_datasets:
        #for source, dataset in ingest_datasets:
            BashOperator(
                task_id=f"ingest_{source}_{dataset}",
                env=CONTAINER_ENV,
                bash_command=(
                    f"tupan-ingest --source {source} --dataset {dataset} "
                    f"--partition {partition_expr} "
                    "--{{ params.data_mode }}"
                    #"--mode {{ params.data_mode }}"
                ),
            )

    transform_silver = BashOperator(
        task_id="transform_silver",
        env=CONTAINER_ENV,
        bash_command="tupan-transform silver ",
        #bash_command="tupan-transform silver --mode {{ params.data_mode }}",
    )

    build_gold_duckdb = BashOperator(
        task_id="build_gold_duckdb",
        env=CONTAINER_ENV,
        bash_command=(
            "mkdir -p /app/data && "
            "cd /app && "
            "cp -n /app/dbt/profiles.yml.example /app/dbt/profiles.yml && "
            "dbt build --project-dir /app/dbt --profiles-dir /app/dbt "
            "--target local_duckdb "
            "--vars '{\"tupan_data_mode\": \"{{ params.data_mode }}\"}'"
        ),
    )

    export_gold_minio = BashOperator(
        task_id="export_gold_minio",
        env=CONTAINER_ENV,
        bash_command=(
            "cd /app && "
            "tupan-transform gold-export --mode {{ params.data_mode }}"
        ),
    )

    validate_gold_summary = BashOperator(
        task_id="validate_gold_summary",
        env=CONTAINER_ENV,
        bash_command="tupan-transform query-summary --mode {{ params.data_mode }}",
    )

    check_databricks_sync = ShortCircuitOperator(
        task_id="check_databricks_sync_enabled",
        python_callable=_should_sync_databricks,
    )

    sync_silver_databricks = BashOperator(
        task_id="sync_silver_databricks",
        env=CONTAINER_ENV,
        bash_command=(
            "tupan-transform databricks-sync "
            "--mode {{ params.data_mode }} "
            "{% if params.year_month %}--year-month {{ params.year_month }}{% endif %}"
        ),
    )

    build_gold_databricks = BashOperator(
        task_id="build_gold_databricks",
        env=CONTAINER_ENV,
        bash_command=(
            "cd /app && "
            "cp -n /app/dbt/profiles.yml.example /app/dbt/profiles.yml && "
            "dbt build --project-dir /app/dbt --profiles-dir /app/dbt "
            "--target databricks "
            "--vars '{\"tupan_data_mode\": \"{{ params.data_mode }}\"}'"
        ),
    )

    (
        preflight_check
        >> ingest_bronze
        >> transform_silver
        >> build_gold_duckdb
        >> export_gold_minio
        >> validate_gold_summary
        >> check_databricks_sync
        >> sync_silver_databricks
        >> build_gold_databricks
    )
