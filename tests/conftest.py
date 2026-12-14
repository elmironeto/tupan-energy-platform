"""Fixtures compartilhadas para testes unitários e de integração da Fase 1."""

from __future__ import annotations

from pathlib import Path

import pytest

from tupan.common.config import Settings


@pytest.fixture
def isolated_settings(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Settings:
    """Fornece instância de Settings isolada de variáveis reais de produção."""
    monkeypatch.setenv("TUPAN_ENV", "test")
    monkeypatch.setenv("TUPAN_CONFIG_DIR", str(tmp_path))
    monkeypatch.setenv("POSTGRES_HOST", "127.0.0.1")
    monkeypatch.setenv("POSTGRES_PORT", "5432")
    monkeypatch.setenv("POSTGRES_DB", "tupan_test")
    monkeypatch.setenv("POSTGRES_USER", "tupan_test_user")
    monkeypatch.setenv("POSTGRES_PASSWORD", "test_pg_secret_value")
    monkeypatch.setenv("MINIO_ENDPOINT_URL", "http://127.0.0.1:9000")
    monkeypatch.setenv("MINIO_APP_ACCESS_KEY", "test_minio_key")
    monkeypatch.setenv("MINIO_APP_SECRET_KEY", "test_minio_secret_value")
    monkeypatch.setenv("DATABRICKS_ENABLED", "false")
    return Settings(_env_file=None)
