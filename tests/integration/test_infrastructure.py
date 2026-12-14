"""Testes de integração da Fase 1 contra PostgreSQL e MinIO em execução local."""

from __future__ import annotations

import uuid

import pytest

from tupan.common.config import Settings
from tupan.common.db import DatabaseClient
from tupan.common.storage import ObjectStorageClient


@pytest.mark.integration
def test_postgres_healthcheck_and_run_lifecycle() -> None:
    settings = Settings()
    db = DatabaseClient(settings)
    assert db.healthcheck() is True

    run_id = db.start_pipeline_run(
        pipeline_name="phase1_smoke_test",
        stage="ingestion",
        source_name="ons",
        dataset_name="smoke_dataset",
        parameters={"test": True},
    )
    db.finish_pipeline_run(
        run_id=run_id,
        status="succeeded",
        records_read=10,
        records_written=10,
        records_rejected=0,
    )


@pytest.mark.integration
def test_minio_buckets_and_roundtrip_write_read_delete() -> None:
    settings = Settings()
    storage = ObjectStorageClient(settings)

    health = storage.healthcheck()
    assert all(health.values()), f"Buckets indisponíveis: {health}"

    key = f"smoke-tests/{uuid.uuid4()}.txt"
    payload = b"tupan-phase1-smoke-payload"
    meta = storage.put_bytes(
        bucket=settings.MINIO_BUCKET_ARTIFACTS,
        key=key,
        data=payload,
        content_type="text/plain",
    )
    try:
        fetched = storage.get_bytes(bucket=settings.MINIO_BUCKET_ARTIFACTS, key=key)
        assert fetched == payload
        assert meta.size_bytes == len(payload)
        assert len(meta.checksum_sha256) == 64
    finally:
        storage.delete_object(bucket=settings.MINIO_BUCKET_ARTIFACTS, key=key)
