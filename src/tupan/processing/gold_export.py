"""Exportação dos marts Gold materializados pelo dbt-duckdb para Parquet no MinIO."""

from __future__ import annotations

import re
import tempfile
from dataclasses import dataclass
from pathlib import Path
from uuid import UUID

from tupan.analytics.duckdb_client import DuckDBAnalyticsClient
from tupan.common.config import Settings
from tupan.common.db import DatabaseClient
from tupan.common.logging import get_logger, set_run_id
from tupan.common.storage import ObjectStorageClient, compute_file_sha256

logger = get_logger(__name__)

_SAFE_IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")

GOLD_MART_MODELS: tuple[str, ...] = (
    "dim_time",
    "dim_geography",
    "dim_energy_source",
    "dim_power_plant",
    "dim_weather_station",
    "fact_energy_generation",
    "fact_weather_observation",
    "fact_hydrological_data",
    "fact_energy_indicators",
    "fact_energy_weather_correlation",
)


@dataclass(frozen=True)
class GoldExportResult:
    """Metadados de um mart Gold publicado em Parquet no bucket tupan-gold."""

    model_name: str
    object_uri: str
    row_count: int
    file_size_bytes: int
    checksum_sha256: str
    is_synthetic: bool


def export_gold_marts_to_minio(
    *,
    settings: Settings,
    storage: ObjectStorageClient,
    db: DatabaseClient,
    duckdb_path: Path,
    schema_name: str = "main_marts",
    data_mode: str = "real",
) -> tuple[UUID, list[GoldExportResult]]:
    """Exporta todas as dimensões e fatos Gold para MinIO e registra linhagem."""
    if data_mode not in {"real", "synthetic"}:
        raise ValueError(f"data_mode inválido: {data_mode}")
    if not _SAFE_IDENTIFIER.match(schema_name):
        raise ValueError(f"Nome de schema inválido: {schema_name!r}")
    is_synthetic = data_mode == "synthetic"

    run_id = db.start_pipeline_run(
        pipeline_name="export_gold_parquet",
        stage="gold",
        source_name="tupan_dbt",
        dataset_name="gold_marts",
        parameters={"duckdb_path": str(duckdb_path), "data_mode": data_mode},
    )
    set_run_id(str(run_id))

    analytics = DuckDBAnalyticsClient(settings, database_path=duckdb_path, enable_s3=False)
    exported: list[GoldExportResult] = []
    try:
        with (
            tempfile.TemporaryDirectory(prefix="tupan_gold_") as tmp_dir,
            analytics.connect(read_only=True) as conn,
        ):
            work = Path(tmp_dir)
            for model in GOLD_MART_MODELS:
                exists = conn.execute(
                    """
                    SELECT COUNT(*) FROM information_schema.tables
                    WHERE table_schema = ? AND table_name = ?
                    """,
                    [schema_name, model],
                ).fetchone()
                if not exists or int(exists[0]) == 0:
                    raise RuntimeError(
                        f"Modelo Gold '{schema_name}.{model}' não encontrado em {duckdb_path}. "
                        "Execute 'dbt build' antes de exportar."
                    )

                out_file = work / f"{model}.parquet"
                dst = out_file.as_posix().replace("'", "''")
                copy_sql = (
                    f'COPY "{schema_name}"."{model}" TO \'{dst}\' '  # noqa: S608
                    "(FORMAT PARQUET, COMPRESSION SNAPPY)"
                )
                conn.execute(copy_sql)
                cnt_sql = f'SELECT COUNT(*) FROM "{schema_name}"."{model}"'  # noqa: S608
                cnt_row = conn.execute(cnt_sql).fetchone()
                row_count = int(cnt_row[0]) if cnt_row else 0

                gold_key = f"{data_mode}/model={model}/data.parquet"
                checksum = compute_file_sha256(out_file)
                stored = storage.put_file(
                    bucket=settings.MINIO_BUCKET_GOLD,
                    key=gold_key,
                    file_path=out_file,
                    content_type="application/octet-stream",
                    checksum_sha256=checksum,
                    metadata={
                        "model": model,
                        "layer": "gold",
                        "is-synthetic": str(is_synthetic).lower(),
                    },
                )
                db.record_data_lineage(
                    run_id=run_id,
                    source_name="tupan_dbt",
                    dataset_name=model,
                    layer="gold",
                    object_uri=stored.uri,
                    file_format="parquet",
                    schema_version="gold_v1",
                    row_count=row_count,
                    file_size_bytes=stored.size_bytes,
                    checksum_sha256=stored.checksum_sha256,
                    is_synthetic=is_synthetic,
                )
                exported.append(
                    GoldExportResult(
                        model_name=model,
                        object_uri=stored.uri,
                        row_count=row_count,
                        file_size_bytes=stored.size_bytes,
                        checksum_sha256=stored.checksum_sha256,
                        is_synthetic=is_synthetic,
                    )
                )

        total_rows = sum(item.row_count for item in exported)
        db.finish_pipeline_run(
            run_id=run_id,
            status="succeeded",
            records_read=total_rows,
            records_written=total_rows,
        )
        return run_id, exported
    except Exception as exc:
        db.finish_pipeline_run(run_id=run_id, status="failed", error_message=str(exc))
        raise
