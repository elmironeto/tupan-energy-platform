"""Cliente operacional PostgreSQL para metadados, checkpoints, linhagem e qualidade."""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from typing import Any
from uuid import UUID

import psycopg
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

from tupan.common.config import Settings
from tupan.common.logging import get_logger

logger = get_logger(__name__)


class DatabaseClient:
    """Encapsula conexões transacionais e operações de metadados no PostgreSQL."""

    def __init__(self, settings: Settings) -> None:
        self._dsn = settings.postgres_dsn

    @contextmanager
    def connection(self) -> Iterator[psycopg.Connection[dict[str, Any]]]:
        """Abre conexão transacional com fechamento determinístico."""
        conn: psycopg.Connection[dict[str, Any]] = psycopg.connect(
            self._dsn,
            row_factory=dict_row,
            connect_timeout=10,
        )
        try:
            yield conn
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

    def healthcheck(self) -> bool:
        """Verifica disponibilidade do PostgreSQL e presença do schema metadata."""
        with self.connection() as conn, conn.cursor() as cur:
            cur.execute(
                """
                SELECT EXISTS (
                    SELECT 1 FROM information_schema.schemata
                    WHERE schema_name = 'metadata'
                ) AS schema_ready
                """
            )
            row = cur.fetchone()
            return bool(row and row["schema_ready"])

    def start_pipeline_run(
        self,
        *,
        pipeline_name: str,
        stage: str,
        source_name: str,
        dataset_name: str,
        parameters: dict[str, Any] | None = None,
    ) -> UUID:
        """Registra início de execução de pipeline e retorna seu run_id UUID."""
        with self.connection() as conn, conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO metadata.pipeline_runs (
                    pipeline_name, stage, source_name, dataset_name, status, parameters
                )
                VALUES (%s, %s, %s, %s, 'running', %s)
                RETURNING run_id
                """,
                (
                    pipeline_name,
                    stage,
                    source_name,
                    dataset_name,
                    Jsonb(parameters or {}),
                ),
            )
            row = cur.fetchone()
            if not row:
                raise RuntimeError("Falha ao criar registro em metadata.pipeline_runs.")
            run_id: UUID = row["run_id"]
            logger.info("Pipeline run iniciada: %s (%s/%s)", run_id, source_name, dataset_name)
            return run_id

    def finish_pipeline_run(
        self,
        *,
        run_id: UUID,
        status: str,
        records_read: int = 0,
        records_written: int = 0,
        records_rejected: int = 0,
        error_message: str | None = None,
    ) -> None:
        """Finaliza o registro de execução com contadores e status terminal."""
        with self.connection() as conn, conn.cursor() as cur:
            cur.execute(
                """
                UPDATE metadata.pipeline_runs
                SET status = %s,
                    finished_at = NOW(),
                    records_read = %s,
                    records_written = %s,
                    records_rejected = %s,
                    error_message = %s
                WHERE run_id = %s
                """,
                (
                    status,
                    records_read,
                    records_written,
                    records_rejected,
                    error_message,
                    run_id,
                ),
            )

    def get_checkpoint(
        self,
        *,
        source_name: str,
        dataset_name: str,
        partition_key: str,
    ) -> dict[str, Any] | None:
        """Recupera checkpoint existente para uma partição específica."""
        with self.connection() as conn, conn.cursor() as cur:
            cur.execute(
                """
                SELECT source_name, dataset_name, partition_key, watermark_value,
                       last_run_id, status, updated_at
                FROM metadata.ingestion_checkpoints
                WHERE source_name = %s
                  AND dataset_name = %s
                  AND partition_key = %s
                """,
                (source_name, dataset_name, partition_key),
            )
            return cur.fetchone()

    def upsert_checkpoint(
        self,
        *,
        source_name: str,
        dataset_name: str,
        partition_key: str,
        watermark_value: str,
        last_run_id: UUID,
        status: str,
    ) -> None:
        """Atualiza ou insere checkpoint de ingestão de forma idempotente."""
        with self.connection() as conn, conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO metadata.ingestion_checkpoints (
                    source_name, dataset_name, partition_key,
                    watermark_value, last_run_id, status, updated_at
                )
                VALUES (%s, %s, %s, %s, %s, %s, NOW())
                ON CONFLICT (source_name, dataset_name, partition_key)
                DO UPDATE SET
                    watermark_value = EXCLUDED.watermark_value,
                    last_run_id = EXCLUDED.last_run_id,
                    status = EXCLUDED.status,
                    updated_at = NOW()
                """,
                (
                    source_name,
                    dataset_name,
                    partition_key,
                    watermark_value,
                    last_run_id,
                    status,
                ),
            )

    def record_data_lineage(
        self,
        *,
        run_id: UUID,
        source_name: str,
        dataset_name: str,
        layer: str,
        object_uri: str,
        file_format: str,
        schema_version: str,
        row_count: int,
        file_size_bytes: int,
        checksum_sha256: str,
        is_synthetic: bool,
    ) -> UUID:
        """Registra artefato persistido com checksum, origem e flag sintética."""
        with self.connection() as conn, conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO metadata.data_lineage (
                    run_id, source_name, dataset_name, layer, object_uri,
                    file_format, schema_version, row_count, file_size_bytes,
                    checksum_sha256, is_synthetic
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                RETURNING lineage_id
                """,
                (
                    run_id,
                    source_name,
                    dataset_name,
                    layer,
                    object_uri,
                    file_format,
                    schema_version,
                    row_count,
                    file_size_bytes,
                    checksum_sha256,
                    is_synthetic,
                ),
            )
            row = cur.fetchone()
            if not row:
                raise RuntimeError("Falha ao registrar linhagem em metadata.data_lineage.")
            lineage_id: UUID = row["lineage_id"]
            return lineage_id

    def record_quality_check(
        self,
        *,
        run_id: UUID,
        dataset_name: str,
        layer: str,
        rule_name: str,
        severity: str,
        passed: bool,
        failed_rows: int = 0,
        total_rows: int = 0,
        details: dict[str, Any] | None = None,
    ) -> UUID:
        """Persiste resultado de validação de qualidade na tabela quality.check_results."""
        with self.connection() as conn, conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO quality.check_results (
                    run_id, dataset_name, layer, rule_name, severity,
                    passed, failed_rows, total_rows, details
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
                RETURNING check_id
                """,
                (
                    run_id,
                    dataset_name,
                    layer,
                    rule_name,
                    severity,
                    passed,
                    failed_rows,
                    total_rows,
                    Jsonb(details or {}),
                ),
            )
            row = cur.fetchone()
            if not row:
                raise RuntimeError("Falha ao registrar check em quality.check_results.")
            check_id: UUID = row["check_id"]
            return check_id
