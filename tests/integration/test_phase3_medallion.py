"""Teste de integração ponta a ponta da Fase 3 (Bronze -> Silver -> dbt -> Gold Parquet)."""

from __future__ import annotations

import os
import subprocess
from pathlib import Path

import pytest

from tupan.analytics.duckdb_client import DuckDBAnalyticsClient
from tupan.common.config import Settings
from tupan.common.db import DatabaseClient
from tupan.common.storage import ObjectStorageClient
from tupan.ingestion.aneel import ANEELSigaConnector
from tupan.ingestion.base import IngestionRequest
from tupan.ingestion.inmet import INMETConnector
from tupan.ingestion.ons import ONSConnector
from tupan.processing.gold_export import GOLD_MART_MODELS, export_gold_marts_to_minio
from tupan.processing.silver import SilverTransformer


@pytest.mark.integration
def test_phase3_medallion_synthetic_end_to_end(tmp_path: Path) -> None:
    settings = Settings()
    db = DatabaseClient(settings)
    storage = ObjectStorageClient(settings)

    # 1. Garante artefatos Bronze sintéticos completos
    ONSConnector(dataset="geracao_usina", settings=settings, storage=storage, db=db).run(
        IngestionRequest(partition_key="2026-01", synthetic=True, force_reprocess=True)
    )
    ONSConnector(dataset="fator_capacidade", settings=settings, storage=storage, db=db).run(
        IngestionRequest(partition_key="2026-01", synthetic=True, force_reprocess=True)
    )
    ANEELSigaConnector(settings=settings, storage=storage, db=db).run(
        IngestionRequest(partition_key="2026-01-01", synthetic=True, force_reprocess=True)
    )
    INMETConnector(settings=settings, storage=storage, db=db).run(
        IngestionRequest(partition_key="2026", synthetic=True, force_reprocess=True)
    )

    # 2. Bronze -> Silver em Parquet + qualidade no PostgreSQL
    silver = SilverTransformer(settings=settings, storage=storage, db=db)
    silver_results = silver.run_all(is_synthetic=True)
    produced_datasets = {r.silver_dataset for r in silver_results}
    assert {
        "ons_geracao_usina",
        "ons_fator_capacidade",
        "aneel_siga",
        "inmet_stations",
        "inmet_observations",
    }.issubset(produced_datasets)

    # 3. dbt build (staging -> intermediate -> marts + testes dbt) no DuckDB isolado
    duckdb_file = tmp_path / "test_tupan_gold.duckdb"
    duckdb_tmp = tmp_path / "duckdb_tmp"
    duckdb_tmp.mkdir()
    profiles_dir = tmp_path / "dbt_profiles"
    profiles_dir.mkdir()
    (profiles_dir / "profiles.yml").write_text(
        Path("dbt/profiles.yml.example").read_text(encoding="utf-8"),
        encoding="utf-8",
    )

    env = os.environ.copy()
    env.update(
        {
            "TUPAN_DUCKDB_PATH": str(duckdb_file),
            "TUPAN_DUCKDB_TEMP_DIR": str(duckdb_tmp),
            "MINIO_ENDPOINT_URL": settings.MINIO_ENDPOINT_URL,
            "MINIO_APP_ACCESS_KEY": settings.MINIO_APP_ACCESS_KEY,
            "MINIO_APP_SECRET_KEY": settings.MINIO_APP_SECRET_KEY,
            "MINIO_REGION": settings.MINIO_REGION,
            "MINIO_BUCKET_SILVER": settings.MINIO_BUCKET_SILVER,
        }
    )
    dbt_bin = str(Path(".venv/bin/dbt").resolve())
    proc = subprocess.run(  # noqa: S603
        [
            dbt_bin,
            "build",
            "--project-dir",
            "dbt",
            "--profiles-dir",
            str(profiles_dir),
            "--target",
            "local_duckdb",
            "--vars",
            '{"tupan_data_mode": "synthetic", "min_correlation_hours": 1}',
        ],
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, f"dbt build falhou:\n{proc.stdout}\n{proc.stderr}"

    # 4. Exporta Gold para tupan-gold no MinIO e consulta via DuckDBAnalyticsClient
    _, exported = export_gold_marts_to_minio(
        settings=settings,
        storage=storage,
        db=db,
        duckdb_path=duckdb_file,
        data_mode="synthetic",
    )
    assert {e.model_name for e in exported} == set(GOLD_MART_MODELS)

    analytics = DuckDBAnalyticsClient(settings)
    summary = analytics.summarize_gold_energy_by_source(data_mode="synthetic")
    assert len(summary) > 0
