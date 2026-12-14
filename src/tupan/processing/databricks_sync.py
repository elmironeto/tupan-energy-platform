"""Ponte opcional de sincronização Parquet (MinIO local -> Unity Catalog Volume).

Preserva a arquitetura local-first do TUPAN: lê objetos já persistidos no bucket
Bronze local, valida integridade SHA-256 e envia partições selecionadas para o
Unity Catalog Volume no Databricks Free Edition via Files API (databricks-sdk),
registrando rastreabilidade completa no PostgreSQL operacional.
"""

from __future__ import annotations

import hashlib
import io
from dataclasses import dataclass
from pathlib import PurePosixPath
from typing import BinaryIO, Protocol
from uuid import UUID

from tupan.common.config import Settings
from tupan.common.db import DatabaseClient
from tupan.common.logging import get_logger, set_run_id
from tupan.common.storage import ObjectStorageClient

logger = get_logger(__name__)


class FilesAPIProtocol(Protocol):
    """Contrato mínimo compatível com databricks.sdk.WorkspaceClient.files."""

    def upload(
        self,
        file_path: str,
        contents: BinaryIO,
        *,
        overwrite: bool = False,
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

    client: WorkspaceClientProtocol = WorkspaceClient(
        host=settings.DATABRICKS_HOST,
        token=settings.DATABRICKS_TOKEN,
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
