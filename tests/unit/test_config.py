"""Testes unitários para o módulo de configuração centralizada."""

from __future__ import annotations

from pathlib import Path

import pytest
from pydantic import ValidationError

from tupan.common.config import Settings


@pytest.mark.unit
def test_settings_builds_valid_dsn_and_buckets(isolated_settings: Settings) -> None:
    assert "dbname=tupan_test" in isolated_settings.postgres_dsn
    assert "user=tupan_test_user" in isolated_settings.postgres_dsn
    assert isolated_settings.buckets == {
        "bronze": "tupan-bronze",
        "silver": "tupan-silver",
        "gold": "tupan-gold",
        "artifacts": "tupan-artifacts",
    }
    assert isolated_settings.databricks_bronze_volume_path == "/Volumes/tupan/bronze/landing"


@pytest.mark.unit
def test_settings_rejects_empty_password(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("POSTGRES_USER", "u")
    monkeypatch.setenv("POSTGRES_PASSWORD", "   ")
    monkeypatch.setenv("MINIO_APP_ACCESS_KEY", "k")
    monkeypatch.setenv("MINIO_APP_SECRET_KEY", "s")
    with pytest.raises(ValidationError):
        Settings(_env_file=None)


@pytest.mark.unit
def test_settings_validates_databricks_when_enabled(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("POSTGRES_USER", "u")
    monkeypatch.setenv("POSTGRES_PASSWORD", "secret_pg")
    monkeypatch.setenv("MINIO_APP_ACCESS_KEY", "k")
    monkeypatch.setenv("MINIO_APP_SECRET_KEY", "secret_s3")
    monkeypatch.setenv("DATABRICKS_ENABLED", "true")
    monkeypatch.setenv("DATABRICKS_HOST", "http://insecure.example.com")
    monkeypatch.setenv("DATABRICKS_TOKEN", "dapi_token")
    with pytest.raises(ValidationError, match="https://"):
        Settings(_env_file=None)


@pytest.mark.unit
def test_load_app_yaml_reads_defaults_from_repo_config(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("TUPAN_CONFIG_DIR", str(Path("config")))
    monkeypatch.setenv("POSTGRES_USER", "u")
    monkeypatch.setenv("POSTGRES_PASSWORD", "secret_pg")
    monkeypatch.setenv("MINIO_APP_ACCESS_KEY", "k")
    monkeypatch.setenv("MINIO_APP_SECRET_KEY", "secret_s3")
    monkeypatch.setenv("DATABRICKS_ENABLED", "false")
    settings = Settings(_env_file=None)
    app_cfg = settings.load_app_yaml()
    assert app_cfg.default_timezone == "UTC"
    assert app_cfg.duckdb.memory_limit == "2GB"
    assert app_cfg.databricks_free.max_files_per_batch == 25
    assert app_cfg.ingestion.require_explicit_synthetic_flag is True
