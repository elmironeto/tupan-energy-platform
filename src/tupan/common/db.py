"""Cliente operacional PostgreSQL para metadados, checkpoints e health checks."""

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
