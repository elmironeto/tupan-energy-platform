"""Testes unitários para o adaptador de sincronização Databricks Unity Catalog Volume."""

from __future__ import annotations

import hashlib
from typing import Any, BinaryIO
from uuid import UUID, uuid4

import pytest

from tupan.common.config import Settings
from tupan.processing.databricks_sync import DatabricksVolumeSync


class _FakeStorage:
    def __init__(self, objects: dict[str, bytes]) -> None:
        self._objects = objects

    def get_bytes(self, *, bucket: str, key: str) -> bytes:
        del bucket
        if key not in self._objects:
            raise KeyError(f"Objeto não encontrado: {key}")
        return self._objects[key]


class _FakeDB:
    def __init__(self) -> None:
        self.started: list[dict[str, Any]] = []
        self.finished: list[dict[str, Any]] = []

    def start_pipeline_run(self, **kwargs: Any) -> UUID:
        self.started.append(kwargs)
        return uuid4()

    def finish_pipeline_run(self, **kwargs: Any) -> None:
        self.finished.append(kwargs)


class _FakeFilesAPI:
    def __init__(self, fail_on: set[str] | None = None) -> None:
        self.uploads: dict[str, bytes] = {}
        self._fail_on = fail_on or set()

    def upload(self, file_path: str, contents: BinaryIO, *, overwrite: bool = False) -> None:
        del overwrite
        if file_path in self._fail_on:
            raise OSError("Erro simulado na Files API")
        self.uploads[file_path] = contents.read()


class _FakeWorkspaceClient:
    def __init__(self, fail_on: set[str] | None = None) -> None:
        self._files = _FakeFilesAPI(fail_on=fail_on)

    @property
    def files(self) -> _FakeFilesAPI:
        return self._files


def _make_databricks_settings(
    monkeypatch: pytest.MonkeyPatch,
    *,
    enabled: bool = True,
) -> Settings:
    monkeypatch.setenv("POSTGRES_USER", "tupan_test")
    monkeypatch.setenv("POSTGRES_PASSWORD", "test_pg_secret")
    monkeypatch.setenv("MINIO_APP_ACCESS_KEY", "test_minio_key")
    monkeypatch.setenv("MINIO_APP_SECRET_KEY", "test_minio_secret")
    monkeypatch.setenv("DATABRICKS_ENABLED", "true" if enabled else "false")
    if enabled:
        monkeypatch.setenv("DATABRICKS_HOST", "https://dbc-example.cloud.databricks.com")
        monkeypatch.setenv("DATABRICKS_TOKEN", "dapi_test_token_value")
        monkeypatch.setenv("DATABRICKS_HTTP_PATH", "/sql/1.0/warehouses/test123")
        monkeypatch.setenv("DATABRICKS_CATALOG", "tupan")
        monkeypatch.setenv("DATABRICKS_VOLUME_BRONZE", "landing")
    return Settings(_env_file=None)


@pytest.mark.unit
def test_sync_separates_real_and_synthetic_namespaces(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    settings = _make_databricks_settings(monkeypatch, enabled=True)
    payload = b"PAR1-fake-parquet-bytes"
    key = "source=ons/dataset=geracao_usina/ingestion_date=2026-12-08/part-000.parquet"
    storage = _FakeStorage({key: payload})
    db = _FakeDB()
    ws = _FakeWorkspaceClient()

    sync = DatabricksVolumeSync(
        settings=settings,
        storage=storage,  # type: ignore[arg-type]
        db=db,  # type: ignore[arg-type]
        workspace_client=ws,
    )

    _, results = sync.sync_objects(
        source_name="ons",
        dataset_name="geracao_usina",
        object_keys=[key],
        is_synthetic=True,
    )

    expected_path = f"/Volumes/tupan/bronze/landing/synthetic/{key}"
    assert len(results) == 1
    assert results[0].target_volume_path == expected_path
    assert results[0].checksum_sha256 == hashlib.sha256(payload).hexdigest()
    assert results[0].is_synthetic is True
    assert ws.files.uploads[expected_path] == payload
    assert db.finished[-1]["status"] == "succeeded"


@pytest.mark.unit
def test_sync_blocks_when_adapter_disabled(monkeypatch: pytest.MonkeyPatch) -> None:
    settings = _make_databricks_settings(monkeypatch, enabled=False)
    sync = DatabricksVolumeSync(
        settings=settings,
        storage=_FakeStorage({}),  # type: ignore[arg-type]
        db=_FakeDB(),  # type: ignore[arg-type]
        workspace_client=_FakeWorkspaceClient(),
    )

    with pytest.raises(RuntimeError, match="DATABRICKS_ENABLED"):
        sync.sync_objects(
            source_name="ons",
            dataset_name="geracao_usina",
            object_keys=["sample.parquet"],
        )


@pytest.mark.unit
def test_sync_rejects_oversized_batch_and_path_traversal(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    settings = _make_databricks_settings(monkeypatch, enabled=True)
    sync = DatabricksVolumeSync(
        settings=settings,
        storage=_FakeStorage({}),  # type: ignore[arg-type]
        db=_FakeDB(),  # type: ignore[arg-type]
        workspace_client=_FakeWorkspaceClient(),
    )

    with pytest.raises(ValueError, match="limite seguro"):
        sync.sync_objects(
            source_name="inmet",
            dataset_name="estacoes",
            object_keys=[f"f{i}.parquet" for i in range(5)],
            max_files_per_batch=3,
        )

    with pytest.raises(ValueError, match="path traversal"):
        sync.build_target_volume_path(source_key="../escape.parquet", is_synthetic=False)


@pytest.mark.unit
def test_sync_records_partial_success_when_one_file_fails(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    settings = _make_databricks_settings(monkeypatch, enabled=True)
    k1 = "source=ons/ok.parquet"
    k2 = "source=ons/fail.parquet"
    storage = _FakeStorage({k1: b"ok", k2: b"fail"})
    db = _FakeDB()
    ws = _FakeWorkspaceClient(fail_on={f"/Volumes/tupan/bronze/landing/real/{k2}"})

    sync = DatabricksVolumeSync(
        settings=settings,
        storage=storage,  # type: ignore[arg-type]
        db=db,  # type: ignore[arg-type]
        workspace_client=ws,
    )

    _, results = sync.sync_objects(
        source_name="ons",
        dataset_name="geracao_usina",
        object_keys=[k1, k2],
        is_synthetic=False,
    )

    assert len(results) == 1
    assert db.finished[-1]["status"] == "partial_success"
    assert db.finished[-1]["records_written"] == 1
    assert db.finished[-1]["records_rejected"] == 1
