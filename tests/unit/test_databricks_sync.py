"""Testes unitários para o subcomando databricks-sync (recorte Silver -> Unity Catalog)."""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from typing import Any
from uuid import UUID, uuid4

import duckdb
import pytest

from tupan.common.config import Settings
from tupan.processing.databricks_sync import build_slice_sql, sync_silver_to_databricks


class _FakeDB:
    def __init__(self) -> None:
        self.runs: dict[UUID, dict[str, Any]] = {}
        self.lineage: list[dict[str, Any]] = []

    def start_pipeline_run(self, **kwargs: Any) -> UUID:
        run_id = uuid4()
        self.runs[run_id] = {"status": "running", **kwargs}
        return run_id

    def finish_pipeline_run(self, *, run_id: UUID, **kwargs: Any) -> None:
        self.runs[run_id].update(kwargs)

    def record_data_lineage(self, **kwargs: Any) -> UUID:
        self.lineage.append(kwargs)
        return uuid4()


class _FakeDuckClient:
    @contextmanager
    def connect(self, *, read_only: bool = False) -> Iterator[duckdb.DuckDBPyConnection]:
        del read_only
        conn = duckdb.connect(":memory:")
        try:
            yield conn
        finally:
            conn.close()


class _FakeFilesAPI:
    def __init__(self) -> None:
        self.uploads: list[tuple[str, int, bool]] = []

    def upload(self, file_path: str, contents: Any, *, overwrite: bool = False) -> None:
        payload = contents.read()
        self.uploads.append((file_path, len(payload), overwrite))


class _FakeStatementAPI:
    def __init__(self) -> None:
        self.statements: list[str] = []

    def execute_statement(
        self,
        *,
        warehouse_id: str,
        statement: str,
        wait_timeout: str = "50s",
    ) -> Any:
        del warehouse_id, wait_timeout
        self.statements.append(statement)
        status = type("Status", (), {"state": "SUCCEEDED", "error": None})()
        return type("Response", (), {"status": status})()


class _FakeWorkspaceClient:
    def __init__(self) -> None:
        self.files = _FakeFilesAPI()
        self.statement_execution = _FakeStatementAPI()


@pytest.mark.unit
def test_build_slice_sql_filters_temporal_datasets() -> None:
    ons_sql = build_slice_sql(
        silver_bucket="tupan-silver",
        data_mode="real",
        dataset_name="ons_geracao_usina",
        year_month="2024-01",
    )
    assert "event_ts_utc" in ons_sql
    assert "2024-01" in ons_sql

    aneel_sql = build_slice_sql(
        silver_bucket="tupan-silver",
        data_mode="real",
        dataset_name="aneel_siga",
        year_month="2024-01",
    )
    assert "WHERE" not in aneel_sql


@pytest.mark.unit
def test_sync_silver_to_databricks_uploads_and_creates_delta_tables(
    isolated_settings: Settings,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("DATABRICKS_HTTP_PATH", "/sql/1.0/warehouses/abc123warehouse")
    monkeypatch.setenv("DATABRICKS_CATALOG", "tupan")
    monkeypatch.setenv("DATABRICKS_SCHEMA_SILVER", "silver")

    # Substitui build_slice_sql para gerar dados em memória sem exigir MinIO
    import tupan.processing.databricks_sync as mod

    monkeypatch.setattr(
        mod,
        "build_slice_sql",
        lambda **kwargs: f"SELECT '{kwargs['dataset_name']}' AS ds, 1 AS val",
    )

    db = _FakeDB()
    ws = _FakeWorkspaceClient()
    run_id, results = sync_silver_to_databricks(
        settings=isolated_settings,
        db=db,  # type: ignore[arg-type]
        data_mode="real",
        year_month="2024-01",
        datasets=["ons_geracao_usina", "aneel_siga"],
        analytics_client=_FakeDuckClient(),  # type: ignore[arg-type]
        workspace_client=ws,
    )

    assert run_id is not None
    assert len(results) == 2
    assert len(ws.files.uploads) == 2
    assert ws.files.uploads[0][0] == (
        "/Volumes/tupan/silver/staging_uploads/real/ons_geracao_usina.parquet"
    )
    stmts = ws.statement_execution.statements
    assert any("CREATE VOLUME IF NOT EXISTS `tupan`.`silver`.`staging_uploads`" in s for s in stmts)
    assert any("CREATE OR REPLACE TABLE `tupan`.`silver`.`ons_geracao_usina`" in s for s in stmts)
    assert len(db.lineage) == 2
    assert db.runs[run_id]["status"] == "succeeded"


@pytest.mark.unit
def test_sync_silver_rejects_invalid_year_month(isolated_settings: Settings) -> None:
    db = _FakeDB()
    with pytest.raises(ValueError, match="Recorte temporal inválido"):
        sync_silver_to_databricks(
            settings=isolated_settings,
            db=db,  # type: ignore[arg-type]
            year_month="2024-13",
            dry_run=True,
        )
