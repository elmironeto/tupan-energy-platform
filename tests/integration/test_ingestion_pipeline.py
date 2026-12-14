"""Testes de integração da Fase 2 gravando artefatos sintéticos no PostgreSQL + MinIO."""

from __future__ import annotations

import pytest

from tupan.common.config import Settings
from tupan.common.db import DatabaseClient
from tupan.common.storage import ObjectStorageClient
from tupan.ingestion.aneel import ANEELSigaConnector
from tupan.ingestion.base import BaseConnector, IngestionRequest
from tupan.ingestion.inmet import INMETConnector
from tupan.ingestion.ons import ONSConnector


@pytest.mark.integration
def test_all_phase2_connectors_end_to_end_synthetic_and_idempotent() -> None:
    settings = Settings()
    db = DatabaseClient(settings)
    storage = ObjectStorageClient(settings)

    connectors: list[tuple[BaseConnector, str]] = [
        (
            ONSConnector(dataset="geracao_usina", settings=settings, storage=storage, db=db),
            "2026-11",
        ),
        (
            ONSConnector(dataset="fator_capacidade", settings=settings, storage=storage, db=db),
            "2026-11",
        ),
        (ANEELSigaConnector(settings=settings, storage=storage, db=db), "2026-12-01"),
        (INMETConnector(settings=settings, storage=storage, db=db), "2026"),
    ]

    for connector, partition in connectors:
        first = connector.run(
            IngestionRequest(partition_key=partition, synthetic=True, force_reprocess=True)
        )
        assert first.status == "succeeded"
        assert first.is_synthetic is True
        assert first.object_uri is not None

        bucket_prefix = f"s3://{settings.MINIO_BUCKET_BRONZE}/"
        assert first.object_uri.startswith(bucket_prefix)
        key = first.object_uri.removeprefix(bucket_prefix)
        assert storage.object_exists(bucket=settings.MINIO_BUCKET_BRONZE, key=key) is True

        second = connector.run(IngestionRequest(partition_key=partition, synthetic=True))
        assert second.status == "skipped_idempotent"
