"""Contrato base de conectores com checkpoints, idempotência, qualidade e linhagem."""

from __future__ import annotations

import tempfile
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from uuid import UUID

from tupan.common.config import Settings
from tupan.common.db import DatabaseClient
from tupan.common.logging import get_logger, set_run_id
from tupan.common.storage import ObjectStorageClient, compute_file_sha256

logger = get_logger(__name__)


class SchemaValidationError(ValueError):
    """Levantada quando um artefato ingerido viola regras críticas de schema/qualidade."""


@dataclass(frozen=True)
class IngestionRequest:
    """Parâmetros de uma solicitação de ingestão incremental, reprocessamento ou backfill."""

    partition_key: str
    force_reprocess: bool = False
    synthetic: bool = False
    extra_params: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class ExtractedArtifact:
    """Artefato bruto extraído localmente antes da persistência na camada Bronze."""

    local_path: Path
    filename: str
    file_format: str
    content_type: str
    origin_url: str
    row_count: int
    is_synthetic: bool
    checksum_sha256: str = ""
    extra_metadata: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class SchemaCheck:
    """Resultado individual de uma regra de validação na ingestão Bronze."""

    rule_name: str
    passed: bool
    severity: str = "critical"
    failed_rows: int = 0
    total_rows: int = 0
    details: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class IngestionResult:
    """Resumo auditável de uma execução de conector."""

    run_id: UUID | None
    source_name: str
    dataset_name: str
    partition_key: str
    status: str
    object_uri: str | None
    row_count: int
    file_size_bytes: int
    checksum_sha256: str | None
    is_synthetic: bool


class BaseConnector(ABC):
    """Orquestra o ciclo completo de ingestão idempotente para a camada Bronze."""

    source_name: str
    dataset_name: str
    schema_version: str

    def __init__(
        self,
        *,
        settings: Settings,
        storage: ObjectStorageClient,
        db: DatabaseClient,
    ) -> None:
        self._settings = settings
        self._storage = storage
        self._db = db

    @abstractmethod
    def extract(self, request: IngestionRequest, work_dir: Path) -> ExtractedArtifact:
        """Obtém o artefato da fonte real ou do gerador sintético explícito."""

    @abstractmethod
    def validate(self, artifact: ExtractedArtifact) -> list[SchemaCheck]:
        """Executa validações de schema e integridade sobre o artefato extraído."""

    def _checkpoint_partition(self, request: IngestionRequest) -> str:
        """Isola checkpoints sintéticos para nunca bloquear ingestões reais."""
        if request.synthetic:
            return f"synthetic:{request.partition_key}"
        return request.partition_key

    def build_bronze_key(
        self,
        *,
        partition_key: str,
        run_id: UUID,
        filename: str,
        is_synthetic: bool,
        ingestion_date_utc: str,
    ) -> str:
        """Gera chave determinística particionada, separando dados reais de sintéticos."""
        prefix = "synthetic/" if is_synthetic else ""
        return (
            f"{prefix}source={self.source_name}/dataset={self.dataset_name}/"
            f"partition={partition_key}/ingestion_date={ingestion_date_utc}/"
            f"run_id={run_id}/{filename}"
        )

    def run(self, request: IngestionRequest) -> IngestionResult:
        """Executa ingestão idempotente com checkpoint, validação, Bronze e linhagem."""
        cp_partition = self._checkpoint_partition(request)
        existing_cp = self._db.get_checkpoint(
            source_name=self.source_name,
            dataset_name=self.dataset_name,
            partition_key=cp_partition,
        )
        if (
            existing_cp
            and existing_cp.get("status") == "completed"
            and not request.force_reprocess
        ):
            logger.info(
                "Partição %s/%s [%s] já concluída (watermark=%s). Pulando por idempotência.",
                self.source_name,
                self.dataset_name,
                cp_partition,
                existing_cp.get("watermark_value"),
            )
            return IngestionResult(
                run_id=existing_cp.get("last_run_id"),
                source_name=self.source_name,
                dataset_name=self.dataset_name,
                partition_key=request.partition_key,
                status="skipped_idempotent",
                object_uri=None,
                row_count=0,
                file_size_bytes=0,
                checksum_sha256=existing_cp.get("watermark_value"),
                is_synthetic=request.synthetic,
            )

        stage = "backfill" if request.force_reprocess else "ingestion"
        run_id = self._db.start_pipeline_run(
            pipeline_name=f"ingest_{self.source_name}_{self.dataset_name}",
            stage=stage,
            source_name=self.source_name,
            dataset_name=self.dataset_name,
            parameters={
                "partition_key": request.partition_key,
                "force_reprocess": request.force_reprocess,
                "synthetic": request.synthetic,
                **request.extra_params,
            },
        )
        set_run_id(str(run_id))

        try:
            with tempfile.TemporaryDirectory(prefix="tupan_ingest_") as tmp_dir:
                artifact = self.extract(request, Path(tmp_dir))
                if request.synthetic and not artifact.is_synthetic:
                    raise SchemaValidationError(
                        "Violação de governança: execução sintética "
                        "sem marcação is_synthetic=True."
                    )

                checksum = artifact.checksum_sha256 or compute_file_sha256(artifact.local_path)
                checks = self.validate(artifact)

                blocking_failures: list[str] = []
                for check in checks:
                    self._db.record_quality_check(
                        run_id=run_id,
                        dataset_name=self.dataset_name,
                        layer="bronze",
                        rule_name=check.rule_name,
                        severity=check.severity,
                        passed=check.passed,
                        failed_rows=check.failed_rows,
                        total_rows=check.total_rows,
                        details=check.details,
                    )
                    if not check.passed and check.severity in {"critical", "error"}:
                        blocking_failures.append(f"{check.rule_name}: {check.details}")

                if blocking_failures:
                    raise SchemaValidationError(
                        "Falha em validações críticas de schema/qualidade: "
                        + "; ".join(blocking_failures)
                    )

                # Idempotência por conteúdo em snapshots reprocessados sem mudança real
                if (
                    existing_cp
                    and existing_cp.get("watermark_value") == checksum
                    and not request.force_reprocess
                ):
                    self._db.finish_pipeline_run(
                        run_id=run_id,
                        status="succeeded",
                        records_read=artifact.row_count,
                        records_written=0,
                    )
                    return IngestionResult(
                        run_id=run_id,
                        source_name=self.source_name,
                        dataset_name=self.dataset_name,
                        partition_key=request.partition_key,
                        status="skipped_unchanged",
                        object_uri=None,
                        row_count=artifact.row_count,
                        file_size_bytes=artifact.local_path.stat().st_size,
                        checksum_sha256=checksum,
                        is_synthetic=artifact.is_synthetic,
                    )

                ingestion_date_utc = datetime.now(tz=UTC).strftime("%Y-%m-%d")
                bronze_key = self.build_bronze_key(
                    partition_key=request.partition_key,
                    run_id=run_id,
                    filename=artifact.filename,
                    is_synthetic=artifact.is_synthetic,
                    ingestion_date_utc=ingestion_date_utc,
                )

                stored = self._storage.put_file(
                    bucket=self._settings.MINIO_BUCKET_BRONZE,
                    key=bronze_key,
                    file_path=artifact.local_path,
                    content_type=artifact.content_type,
                    checksum_sha256=checksum,
                    metadata={
                        "source": self.source_name,
                        "dataset": self.dataset_name,
                        "partition": request.partition_key,
                        "schema-version": self.schema_version,
                        "is-synthetic": str(artifact.is_synthetic).lower(),
                        "origin-url": artifact.origin_url[:256],
                    },
                )

                self._db.record_data_lineage(
                    run_id=run_id,
                    source_name=self.source_name,
                    dataset_name=self.dataset_name,
                    layer="bronze",
                    object_uri=stored.uri,
                    file_format=artifact.file_format,
                    schema_version=self.schema_version,
                    row_count=artifact.row_count,
                    file_size_bytes=stored.size_bytes,
                    checksum_sha256=stored.checksum_sha256,
                    is_synthetic=artifact.is_synthetic,
                )

                self._db.upsert_checkpoint(
                    source_name=self.source_name,
                    dataset_name=self.dataset_name,
                    partition_key=cp_partition,
                    watermark_value=stored.checksum_sha256,
                    last_run_id=run_id,
                    status="completed",
                )

                self._db.finish_pipeline_run(
                    run_id=run_id,
                    status="succeeded",
                    records_read=artifact.row_count,
                    records_written=artifact.row_count,
                    records_rejected=0,
                )

                return IngestionResult(
                    run_id=run_id,
                    source_name=self.source_name,
                    dataset_name=self.dataset_name,
                    partition_key=request.partition_key,
                    status="succeeded",
                    object_uri=stored.uri,
                    row_count=artifact.row_count,
                    file_size_bytes=stored.size_bytes,
                    checksum_sha256=stored.checksum_sha256,
                    is_synthetic=artifact.is_synthetic,
                )
        except Exception as exc:
            self._db.upsert_checkpoint(
                source_name=self.source_name,
                dataset_name=self.dataset_name,
                partition_key=cp_partition,
                watermark_value="failed",
                last_run_id=run_id,
                status="failed",
            )
            self._db.finish_pipeline_run(
                run_id=run_id,
                status="failed",
                error_message=str(exc),
            )
            logger.exception(
                "Erro na ingestão %s/%s [%s]",
                self.source_name,
                self.dataset_name,
                request.partition_key,
            )
            raise
