"""Testes unitários para conectores ONS, ANEEL/SIGA e INMET (idempotência e qualidade)."""

from __future__ import annotations

from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from tupan.common.config import Settings
from tupan.common.storage import StoredObjectMetadata, compute_file_sha256
from tupan.ingestion.aneel import ANEELSigaConnector
from tupan.ingestion.base import ExtractedArtifact, IngestionRequest, SchemaValidationError
from tupan.ingestion.cli import expand_partition_range
from tupan.ingestion.inmet import INMETConnector
from tupan.ingestion.ons import ONSConnector


class _InMemoryDB:
    def __init__(self) -> None:
        self.runs: dict[UUID, dict[str, Any]] = {}
        self.checkpoints: dict[tuple[str, str, str], dict[str, Any]] = {}
        self.lineage: list[dict[str, Any]] = []
        self.checks: list[dict[str, Any]] = []

    def start_pipeline_run(self, **kwargs: Any) -> UUID:
        run_id = uuid4()
        self.runs[run_id] = {"status": "running", **kwargs}
        return run_id

    def finish_pipeline_run(self, *, run_id: UUID, **kwargs: Any) -> None:
        self.runs[run_id].update(kwargs)

    def get_checkpoint(
        self,
        *,
        source_name: str,
        dataset_name: str,
        partition_key: str,
    ) -> dict[str, Any] | None:
        return self.checkpoints.get((source_name, dataset_name, partition_key))

    def upsert_checkpoint(self, **kwargs: Any) -> None:
        key = (kwargs["source_name"], kwargs["dataset_name"], kwargs["partition_key"])
        self.checkpoints[key] = kwargs

    def record_data_lineage(self, **kwargs: Any) -> UUID:
        self.lineage.append(kwargs)
        return uuid4()

    def record_quality_check(self, **kwargs: Any) -> UUID:
        self.checks.append(kwargs)
        return uuid4()


class _InMemoryStorage:
    def __init__(self) -> None:
        self.objects: dict[str, bytes] = {}
        self.metadata: dict[str, dict[str, str]] = {}

    def put_file(
        self,
        *,
        bucket: str,
        key: str,
        file_path: Path,
        content_type: str = "application/octet-stream",
        metadata: dict[str, str] | None = None,
        checksum_sha256: str | None = None,
    ) -> StoredObjectMetadata:
        del content_type
        data = file_path.read_bytes()
        checksum = checksum_sha256 or compute_file_sha256(file_path)
        self.objects[key] = data
        self.metadata[key] = metadata or {}
        return StoredObjectMetadata(
            bucket=bucket,
            key=key,
            uri=f"s3://{bucket}/{key}",
            size_bytes=len(data),
            checksum_sha256=checksum,
        )


@pytest.mark.unit
def test_ons_connector_idempotency_and_reprocess(isolated_settings: Settings) -> None:
    db = _InMemoryDB()
    storage = _InMemoryStorage()
    connector = ONSConnector(
        dataset="geracao_usina",
        settings=isolated_settings,
        storage=storage,  # type: ignore[arg-type]
        db=db,  # type: ignore[arg-type]
    )

    req = IngestionRequest(partition_key="2026-11", synthetic=True)
    first = connector.run(req)
    assert first.status == "succeeded"
    assert first.is_synthetic is True
    assert first.object_uri is not None and "/synthetic/source=ons/" in first.object_uri
    assert db.lineage[-1]["is_synthetic"] is True

    # Segunda execução sem --force deve ser idempotente (skip)
    second = connector.run(req)
    assert second.status == "skipped_idempotent"
    assert len(storage.objects) == 1

    # Reprocessamento explícito (--force) grava novo artefato versionado por run_id
    third = connector.run(
        IngestionRequest(partition_key="2026-11", synthetic=True, force_reprocess=True)
    )
    assert third.status == "succeeded"
    assert len(storage.objects) == 2


@pytest.mark.unit
def test_ons_connector_rejects_broken_schema(
    isolated_settings: Settings,
    tmp_path: Path,
) -> None:
    bad_file = tmp_path / "broken.parquet"
    pq.write_table(pa.table({"coluna_errada": [1, 2]}), bad_file)

    class _BrokenONS(ONSConnector):
        def extract(self, request: IngestionRequest, work_dir: Path) -> ExtractedArtifact:
            del request, work_dir
            return ExtractedArtifact(
                local_path=bad_file,
                filename="broken.parquet",
                file_format="parquet",
                content_type="application/octet-stream",
                origin_url="synthetic://broken",
                row_count=2,
                is_synthetic=True,
            )

    db = _InMemoryDB()
    storage = _InMemoryStorage()
    connector = _BrokenONS(
        dataset="geracao_usina",
        settings=isolated_settings,
        storage=storage,  # type: ignore[arg-type]
        db=db,  # type: ignore[arg-type]
    )

    with pytest.raises(SchemaValidationError, match="required_columns_present"):
        connector.run(IngestionRequest(partition_key="2026-11", synthetic=True))

    assert len(storage.objects) == 0
    assert any(
        not c["passed"] and c["rule_name"] == "required_columns_present" for c in db.checks
    )


@pytest.mark.unit
def test_aneel_and_inmet_synthetic_connectors(isolated_settings: Settings) -> None:
    db = _InMemoryDB()
    storage = _InMemoryStorage()

    aneel = ANEELSigaConnector(
        settings=isolated_settings,
        storage=storage,  # type: ignore[arg-type]
        db=db,  # type: ignore[arg-type]
    )
    res_aneel = aneel.run(IngestionRequest(partition_key="2026-12-01", synthetic=True))
    assert res_aneel.status == "succeeded"
    assert res_aneel.row_count == 2

    inmet = INMETConnector(
        settings=isolated_settings,
        storage=storage,  # type: ignore[arg-type]
        db=db,  # type: ignore[arg-type]
    )
    res_inmet = inmet.run(IngestionRequest(partition_key="2026", synthetic=True))
    assert res_inmet.status == "succeeded"
    assert res_inmet.row_count == 3
    assert all(entry["is_synthetic"] is True for entry in db.lineage)


@pytest.mark.unit
def test_expand_partition_range_monthly_and_yearly() -> None:
    assert expand_partition_range("2025-11", "2026-02") == [
        "2025-11",
        "2025-12",
        "2026-01",
        "2026-02",
    ]
    assert expand_partition_range("2023", "2025") == ["2023", "2024", "2025"]
