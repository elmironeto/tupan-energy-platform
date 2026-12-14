"""Ponte opcional de sincronização Parquet (MinIO local -> Unity Catalog Volume).

Preserva a arquitetura local-first do TUPAN: lê objetos já persistidos no bucket
Bronze local, valida integridade SHA-256 e envia partições selecionadas para o
Unity Catalog Volume no Databricks Free Edition via Files API (databricks-sdk),
registrando rastreabilidade completa no PostgreSQL operacional.
"""

from __future__ import annotations

import hashlib
import io
import os
import re
import tempfile
from dataclasses import dataclass
from pathlib import Path, PurePosixPath
from typing import Any, BinaryIO, Protocol, cast
from uuid import UUID

from tupan.analytics.duckdb_client import DuckDBAnalyticsClient
from tupan.common.config import Settings
from tupan.common.db import DatabaseClient
from tupan.common.logging import get_logger, set_run_id
from tupan.common.storage import ObjectStorageClient, compute_file_sha256

logger = get_logger(__name__)


class FilesAPIProtocol(Protocol):
    """Contrato mínimo compatível com databricks.sdk.WorkspaceClient.files."""

    def upload(
        self,
        file_path: str,
        contents: BinaryIO, 
        *, 
        overwrite: bool | None = None,
    ) -> None: ...


class WorkspaceClientProtocol(Protocol):
    """Contrato mínimo do cliente Databricks para permitir injeção em testes."""

    @property
    def files(self) -> FilesAPIProtocol: ...


@dataclass(frozen=True)
class SyncFileResult:
    """Resultado auditável de um arquivo sincronizado para Unity Catalog Volume."""

    source_bucket: str
    source_key: str
    target_volume_path: str
    size_bytes: int
    checksum_sha256: str
    is_synthetic: bool


def _build_databricks_client(settings: Settings) -> WorkspaceClientProtocol:
    """Instancia WorkspaceClient sob demanda sem exigir o SDK no perfil local."""
    if not settings.DATABRICKS_ENABLED:
        raise RuntimeError(
            "Adapter Databricks desabilitado. Defina DATABRICKS_ENABLED=true no .env."
        )
    try:
        from databricks.sdk import WorkspaceClient
    except ImportError as exc:
        raise ImportError(
            "Dependência opcional 'databricks-sdk' não instalada. "
            "Execute: make install-databricks"
        ) from exc

    client = cast(
        WorkspaceClientProtocol,
        WorkspaceClient(
            host=settings.DATABRICKS_HOST,
            token=settings.DATABRICKS_TOKEN,
        ),
    )
    return client


class DatabricksVolumeSync:
    """Sincroniza partições Parquet do MinIO local para Unity Catalog Volumes."""

    def __init__(
        self,
        *,
        settings: Settings,
        storage: ObjectStorageClient,
        db: DatabaseClient,
        workspace_client: WorkspaceClientProtocol | None = None,
    ) -> None:
        self._settings = settings
        self._storage = storage
        self._db = db
        self._workspace_client = workspace_client

    @property
    def _client(self) -> WorkspaceClientProtocol:
        if self._workspace_client is None:
            self._workspace_client = _build_databricks_client(self._settings)
        return self._workspace_client

    def build_target_volume_path(
        self,
        *,
        source_key: str,
        is_synthetic: bool,
    ) -> str:
        """Constrói caminho determinístico no Volume separando dados reais de sintéticos."""
        base = PurePosixPath(self._settings.databricks_bronze_volume_path)
        clean_key = source_key.lstrip("/")
        if ".." in PurePosixPath(clean_key).parts:
            raise ValueError(f"Chave de objeto inválida (path traversal): {source_key}")
        namespace = "synthetic" if is_synthetic else "real"
        return str(base / namespace / clean_key)

    def sync_objects(
        self,
        *,
        source_name: str,
        dataset_name: str,
        object_keys: list[str],
        is_synthetic: bool = False,
        overwrite: bool = True,
        max_files_per_batch: int = 25,
    ) -> tuple[UUID, list[SyncFileResult]]:
        """Sincroniza um lote controlado de objetos Bronze do MinIO para o Databricks.

        O limite padrão `max_files_per_batch` protege contra estouro de cotas
        diárias e timeouts serverless do Databricks Free Edition.
        """
        if not self._settings.DATABRICKS_ENABLED:
            raise RuntimeError(
                "Sincronização abortada: DATABRICKS_ENABLED está configurado como false."
            )
        if not object_keys:
            raise ValueError("Informe ao menos uma chave de objeto para sincronização.")
        if len(object_keys) > max_files_per_batch:
            raise ValueError(
                f"Lote de {len(object_keys)} arquivos excede o limite seguro "
                f"({max_files_per_batch}) para o Databricks Free Edition."
            )

        bucket = self._settings.MINIO_BUCKET_BRONZE
        run_id = self._db.start_pipeline_run(
            pipeline_name="databricks_bronze_volume_sync",
            stage="cloud_sync",
            source_name=source_name,
            dataset_name=dataset_name,
            parameters={
                "source_bucket": bucket,
                "file_count": len(object_keys),
                "is_synthetic": is_synthetic,
                "target_volume": self._settings.databricks_bronze_volume_path,
            },
        )
        set_run_id(str(run_id))

        results: list[SyncFileResult] = []
        failed_keys: list[str] = []

        for key in object_keys:
            try:
                payload = self._storage.get_bytes(bucket=bucket, key=key)
                checksum = hashlib.sha256(payload).hexdigest()
                target_path = self.build_target_volume_path(
                    source_key=key,
                    is_synthetic=is_synthetic,
                )
                self._client.files.upload(
                    file_path=target_path,
                    contents=io.BytesIO(payload),
                    overwrite=overwrite,
                )
                results.append(
                    SyncFileResult(
                        source_bucket=bucket,
                        source_key=key,
                        target_volume_path=target_path,
                        size_bytes=len(payload),
                        checksum_sha256=checksum,
                        is_synthetic=is_synthetic,
                    )
                )
                logger.info(
                    "Arquivo sincronizado para Unity Catalog Volume: %s (%d bytes)",
                    target_path,
                    len(payload),
                )
            except Exception as exc:
                failed_keys.append(f"{key}: {exc}")
                logger.exception("Falha ao sincronizar objeto %s", key)

        if failed_keys and results:
            status = "partial_success"
        elif failed_keys:
            status = "failed"
        else:
            status = "succeeded"

        self._db.finish_pipeline_run(
            run_id=run_id,
            status=status,
            records_read=len(object_keys),
            records_written=len(results),
            records_rejected=len(failed_keys),
            error_message="; ".join(failed_keys) if failed_keys else None,
        )

        if status == "failed":
            raise RuntimeError(f"Sincronização Databricks falhou: {'; '.join(failed_keys)}")

        return run_id, results

# =============================================================================
# Fase 3: Sincronização Silver (MinIO) -> Tabelas Delta no Unity Catalog
# =============================================================================
"""Sincronização de recortes Silver (MinIO) para tabelas Delta no Databricks Free Edition."""




logger = get_logger(__name__)

_SAFE_IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_YEAR_MONTH_PATTERN = re.compile(r"^\d{4}-(0[1-9]|1[0-2])$")

SILVER_DATASETS: tuple[str, ...] = (
    "ons_geracao_usina",
    "ons_fator_capacidade",
    "aneel_siga",
    "inmet_stations",
    "inmet_observations",
)

_TEMPORAL_COLUMN_BY_DATASET: dict[str, str] = {
    "ons_geracao_usina": "event_ts_utc",
    "ons_fator_capacidade": "event_ts_utc",
    "inmet_observations": "observation_ts_utc",
}


@dataclass(frozen=True)
class DatabricksSyncResult:
    """Resultado auditável da sincronização de um dataset Silver no Unity Catalog."""

    dataset_name: str
    target_table: str
    volume_path: str
    row_count: int
    file_size_bytes: int
    checksum_sha256: str
    is_synthetic: bool
    dry_run: bool


def _validate_identifier(value: str, label: str) -> str:
    cleaned = value.strip()
    if not _SAFE_IDENTIFIER.match(cleaned):
        raise ValueError(f"Identificador Unity Catalog inválido para {label}: {value!r}")
    return cleaned


def _validate_year_month(year_month: str | None) -> str | None:
    if year_month is None:
        return None
    cleaned = year_month.strip()
    if not _YEAR_MONTH_PATTERN.match(cleaned):
        raise ValueError(
            f"Recorte temporal inválido: {year_month!r}. Use o formato 'YYYY-MM' (ex.: '2024-01')."
        )
    return cleaned


def build_slice_sql(
    *,
    silver_bucket: str,
    data_mode: str,
    dataset_name: str,
    year_month: str | None,
) -> str:
    """Gera consulta DuckDB parametrizada para extrair o recorte Silver do MinIO."""
    s3_glob = f"s3://{silver_bucket}/{data_mode}/dataset={dataset_name}/partition=*/data.parquet"
    ts_col = _TEMPORAL_COLUMN_BY_DATASET.get(dataset_name)
    if year_month and ts_col:
        return (
            f"SELECT * FROM read_parquet('{s3_glob}') "  # noqa: S608
            f"WHERE strftime(CAST({ts_col} AS TIMESTAMP), '%Y-%m') = '{year_month}'"
        )
    return f"SELECT * FROM read_parquet('{s3_glob}')"  # noqa: S608


def _create_workspace_client() -> Any:
    try:
        from databricks.sdk import WorkspaceClient
    except ImportError as exc:
        raise RuntimeError(
            "Pacote 'databricks-sdk' não encontrado. "
            "Instale com: .venv/bin/pip install -e \".[dev,databricks]\""
        ) from exc

    raw_host = os.environ.get("DATABRICKS_HOST", "").strip()
    token = os.environ.get("DATABRICKS_TOKEN", "").strip()
    if not raw_host or not token:
        raise RuntimeError(
            "Variáveis DATABRICKS_HOST e DATABRICKS_TOKEN são obrigatórias. "
            "Carregue o arquivo .env antes de executar."
        )
    host_url = raw_host if raw_host.startswith("https://") else f"https://{raw_host}"
    return WorkspaceClient(host=host_url, token=token)


def _execute_warehouse_sql(
    workspace_client: Any,
    *,
    warehouse_id: str,
    statement: str,
) -> None:
    resp = workspace_client.statement_execution.execute_statement(
        warehouse_id=warehouse_id,
        statement=statement,
        wait_timeout="50s",
    )
    status = getattr(resp, "status", None)
    state = getattr(status, "state", None)
    state_name = getattr(state, "value", str(state))
    if state_name != "SUCCEEDED":
        err_obj = getattr(status, "error", None)
        err_msg = getattr(err_obj, "message", None) or state_name
        raise RuntimeError(f"Falha SQL no Databricks:\n{statement}\nErro: {err_msg}")


def sync_silver_to_databricks(
    *,
    settings: Settings,
    db: DatabaseClient,
    data_mode: str = "real",
    year_month: str | None = None,
    volume_name: str = "staging_uploads",
    datasets: list[str] | None = None,
    dry_run: bool = False,
    analytics_client: DuckDBAnalyticsClient | None = None,
    workspace_client: Any | None = None,
) -> tuple[UUID | None, list[DatabricksSyncResult]]:
    """Extrai recortes Silver do MinIO e materializa tabelas Delta no Unity Catalog."""
    if data_mode not in {"real", "synthetic"}:
        raise ValueError(f"data_mode inválido: {data_mode!r}")

    validated_ym = _validate_year_month(year_month)
    catalog = _validate_identifier(
        os.environ.get("DATABRICKS_CATALOG", "tupan"),
        "DATABRICKS_CATALOG",
    )
    silver_schema = _validate_identifier(
        os.environ.get("DATABRICKS_SCHEMA_SILVER", "silver"),
        "DATABRICKS_SCHEMA_SILVER",
    )
    safe_volume = _validate_identifier(volume_name, "volume_name")

    selected_datasets = list(datasets) if datasets else list(SILVER_DATASETS)
    unknown = sorted(set(selected_datasets) - set(SILVER_DATASETS))
    if unknown:
        raise ValueError(
            f"Datasets Silver desconhecidos: {unknown}. Válidos: {list(SILVER_DATASETS)}"
        )

    is_synthetic = data_mode == "synthetic"
    duck = analytics_client or DuckDBAnalyticsClient(settings)

    warehouse_id = ""
    client: Any = None
    if not dry_run:
        http_path = os.environ.get("DATABRICKS_HTTP_PATH", "").strip()
        if not http_path:
            raise RuntimeError("Variável DATABRICKS_HTTP_PATH não definida no ambiente.")
        warehouse_id = http_path.rstrip("/").split("/")[-1]
        client = workspace_client or _create_workspace_client()

    run_id: UUID | None = None
    if not dry_run:
        run_id = db.start_pipeline_run(
            pipeline_name="sync_silver_databricks",
            stage="silver",
            source_name="tupan_databricks_sync",
            dataset_name="silver_unity_catalog",
            parameters={
                "data_mode": data_mode,
                "year_month": validated_ym,
                "catalog": catalog,
                "silver_schema": silver_schema,
                "volume_name": safe_volume,
                "datasets": selected_datasets,
            },
        )
        set_run_id(str(run_id))

    results: list[DatabricksSyncResult] = []
    try:
        if not dry_run:
            _execute_warehouse_sql(
                client,
                warehouse_id=warehouse_id,
                statement=f"CREATE CATALOG IF NOT EXISTS `{catalog}`",
            )
            _execute_warehouse_sql(
                client,
                warehouse_id=warehouse_id,
                statement=f"CREATE SCHEMA IF NOT EXISTS `{catalog}`.`{silver_schema}`",
            )
            _execute_warehouse_sql(
                client,
                warehouse_id=warehouse_id,
                statement=(
                    f"CREATE VOLUME IF NOT EXISTS `{catalog}`.`{silver_schema}`.`{safe_volume}`"
                ),
            )

        with tempfile.TemporaryDirectory(prefix="tupan_dbx_sync_") as tmp_dir:
            tmp_path = Path(tmp_dir)
            for dataset in selected_datasets:
                local_parquet = tmp_path / f"{dataset}.parquet"
                dst_sql = local_parquet.as_posix().replace("'", "''")
                slice_sql = build_slice_sql(
                    silver_bucket=settings.MINIO_BUCKET_SILVER,
                    data_mode=data_mode,
                    dataset_name=dataset,
                    year_month=validated_ym,
                )

                with duck.connect() as conn:
                    copy_stmt = (
                        f"COPY ({slice_sql}) TO '{dst_sql}' "  # noqa: S608
                        "(FORMAT PARQUET, COMPRESSION SNAPPY)"
                    )
                    conn.execute(copy_stmt)
                    cnt_stmt = f"SELECT COUNT(*) FROM read_parquet('{dst_sql}')"  # noqa: S608
                    row = conn.execute(cnt_stmt).fetchone()
                    row_count = int(row[0]) if row else 0

                size_bytes = local_parquet.stat().st_size
                checksum = compute_file_sha256(local_parquet)
                volume_file = (
                    f"/Volumes/{catalog}/{silver_schema}/{safe_volume}/"
                    f"{data_mode}/{dataset}.parquet"
                )
                target_table = f"`{catalog}`.`{silver_schema}`.`{dataset}`"

                if not dry_run:
                    with local_parquet.open("rb") as fh:
                        client.files.upload(file_path=volume_file, contents=fh, overwrite=True)

                    create_stmt = (
                        f"CREATE OR REPLACE TABLE {target_table} AS "  # noqa: S608
                        f"SELECT * FROM read_files('{volume_file}', format => 'parquet')"
                    )
                    _execute_warehouse_sql(
                        client,
                        warehouse_id=warehouse_id,
                        statement=create_stmt,
                    )

                    assert run_id is not None
                    db.record_data_lineage(
                        run_id=run_id,
                        source_name="tupan_databricks_sync",
                        dataset_name=dataset,
                        layer="silver",
                        object_uri=f"databricks://{catalog}.{silver_schema}.{dataset}",
                        file_format="delta",
                        schema_version="silver_databricks_v1",
                        row_count=row_count,
                        file_size_bytes=size_bytes,
                        checksum_sha256=checksum,
                        is_synthetic=is_synthetic,
                    )

                results.append(
                    DatabricksSyncResult(
                        dataset_name=dataset,
                        target_table=f"{catalog}.{silver_schema}.{dataset}",
                        volume_path=volume_file,
                        row_count=row_count,
                        file_size_bytes=size_bytes,
                        checksum_sha256=checksum,
                        is_synthetic=is_synthetic,
                        dry_run=dry_run,
                    )
                )

        if not dry_run and run_id is not None:
            total_rows = sum(item.row_count for item in results)
            db.finish_pipeline_run(
                run_id=run_id,
                status="succeeded",
                records_read=total_rows,
                records_written=total_rows,
            )
        return run_id, results
    except Exception as exc:
        if not dry_run and run_id is not None:
            db.finish_pipeline_run(
                run_id=run_id,
                status="failed",
                error_message=str(exc),
            )
        raise
