"""Configurações compartilhadas para as DAGs do projeto TUPAN."""

from __future__ import annotations

import os
from datetime import UTC, datetime, timedelta
from typing import Any

DEFAULT_START_DATE = datetime(2024, 1, 1, tzinfo=UTC)

DEFAULT_DAG_ARGS: dict[str, Any] = {
    "owner": "tupan-data-engineering",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
    "execution_timeout": timedelta(minutes=45),
}


def build_container_env() -> dict[str, str]:
    """Garante endpoints internos do Docker Compose para tarefas Airflow."""
    env = dict(os.environ)
    #env.setdefault("POSTGRES_HOST", "postgres")
    env.setdefault("POSTGRES_PORT", "5432")
    env["POSTGRES_HOST"] = "postgres"
    env["MINIO_ENDPOINT_URL"] = "http://minio:9000"
    #env.setdefault("MINIO_ENDPOINT_URL", "http://minio:9000")
    env.setdefault("TUPAN_CONFIG_DIR", "/app/configs")
    return env


def build_medallion_params() -> dict[str, Any]:
    """Parâmetros tipados exibidos na UI do Airflow ao disparar a DAG."""
    from airflow.models.param import Param

    return {
        "data_mode": Param(
            default="real",
            type="string",
            enum=["real", "synthetic"],
            description="Modo de execução do pipeline Medallion (real ou synthetic).",
        ),
        "year_month": Param(
            default="",
            type="string",
            description="Recorte opcional YYYY-MM (ex.: 2024-01) para sync com Databricks.",
        ),
        "enable_databricks_sync": Param(
            default=False,
            type="boolean",
            description="Sincroniza Silver e executa dbt build no Databricks Free Edition.",
        ),
    }
