"""Configuração centralizada e validada da plataforma TUPAN.

Combina variáveis de ambiente (.env) com configurações estruturadas em YAML
(config/app.yaml), mantendo operação local-first e suporte opcional ao
Databricks Free Edition (ADR-002).
"""

from __future__ import annotations

from functools import lru_cache
from pathlib import Path
from typing import Any

import yaml
from pydantic import BaseModel, Field, field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class DuckDBConfig(BaseModel):
    """Parâmetros conservadores de execução embutida do DuckDB."""

    memory_limit: str = "2GB"
    threads: int = Field(default=2, ge=1, le=8)
    temp_directory: str = "data/.duckdb_tmp"


class DatabricksAdapterConfig(BaseModel):
    """Parâmetros operacionais de segurança de cota para o Databricks Free Edition."""

    mode: str = "optional_mirror"
    target_layers: list[str] = Field(default_factory=lambda: ["silver", "gold"])
    max_files_per_batch: int = Field(default=25, ge=1, le=100)
    enforce_synthetic_namespace: bool = True


class IngestionDefaults(BaseModel):
    """Políticas padrão de resiliência para conectores de ingestão."""

    default_timeout_seconds: int = Field(default=30, ge=5, le=300)
    max_retries: int = Field(default=4, ge=0, le=10)
    backoff_base_seconds: float = Field(default=2.0, gt=0.0)
    backoff_max_seconds: float = Field(default=60.0, gt=0.0)
    allow_synthetic_fallback: bool = True
    require_explicit_synthetic_flag: bool = True


class AppYamlConfig(BaseModel):
    """Subconjunto tipado de config/app.yaml."""

    name: str = "tupan-energy-platform"
    version: str = "0.1.0"
    default_timezone: str = "UTC"
    source_reference_timezone: str = "America/Sao_Paulo"
    duckdb: DuckDBConfig = Field(default_factory=DuckDBConfig)
    databricks_free: DatabricksAdapterConfig = Field(default_factory=DatabricksAdapterConfig)
    ingestion: IngestionDefaults = Field(default_factory=IngestionDefaults)


class Settings(BaseSettings):
    """Configurações de ambiente e infraestrutura carregadas via .env / OS env."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
        case_sensitive=True,
    )

    TUPAN_ENV: str = "local"
    TUPAN_LOG_LEVEL: str = "INFO"
    TUPAN_CONFIG_DIR: Path = Path("config")

    # PostgreSQL
    POSTGRES_HOST: str = "127.0.0.1"
    POSTGRES_PORT: int = Field(default=5432, ge=1, le=65535)
    POSTGRES_DB: str = "tupan"
    POSTGRES_USER: str
    POSTGRES_PASSWORD: str

    # Object Storage (MinIO local ou S3 compatível em nuvem)
    MINIO_ENDPOINT_URL: str = "http://127.0.0.1:9000"
    MINIO_REGION: str = "us-east-1"
    MINIO_USE_SSL: bool = False
    MINIO_APP_ACCESS_KEY: str
    MINIO_APP_SECRET_KEY: str

    MINIO_BUCKET_BRONZE: str = "tupan-bronze"
    MINIO_BUCKET_SILVER: str = "tupan-silver"
    MINIO_BUCKET_GOLD: str = "tupan-gold"
    MINIO_BUCKET_ARTIFACTS: str = "tupan-artifacts"

    # Cloud Lakehouse Adapter Opcional — Databricks Free Edition (ADR-002)
    DATABRICKS_ENABLED: bool = False
    DATABRICKS_HOST: str = ""
    DATABRICKS_TOKEN: str = ""
    DATABRICKS_HTTP_PATH: str = ""
    DATABRICKS_CATALOG: str = "tupan"
    DATABRICKS_SCHEMA_BRONZE: str = "bronze"
    DATABRICKS_SCHEMA_SILVER: str = "silver"
    DATABRICKS_SCHEMA_GOLD: str = "gold"
    DATABRICKS_VOLUME_BRONZE: str = "landing"

    @field_validator("POSTGRES_PASSWORD", "MINIO_APP_SECRET_KEY")
    @classmethod
    def validate_non_empty_secret(cls, value: str) -> str:
        """Impede execução com segredos obrigatórios vazios."""
        if not value or not value.strip():
            raise ValueError("Credencial obrigatória não pode ser vazia.")
        return value

    @model_validator(mode="after")
    def validate_databricks_when_enabled(self) -> Settings:
        """Exige credenciais Databricks apenas quando o adaptador estiver ativo."""
        if self.DATABRICKS_ENABLED:
            if not self.DATABRICKS_HOST.startswith("https://"):
                raise ValueError(
                    "DATABRICKS_HOST deve iniciar com 'https://' quando habilitado."
                )
            if not self.DATABRICKS_TOKEN.strip():
                raise ValueError(
                    "DATABRICKS_TOKEN é obrigatório quando DATABRICKS_ENABLED=true."
                )
        return self

    @property
    def postgres_dsn(self) -> str:
        """Retorna string de conexão PostgreSQL em formato libpq."""
        return (
            f"host={self.POSTGRES_HOST} "
            f"port={self.POSTGRES_PORT} "
            f"dbname={self.POSTGRES_DB} "
            f"user={self.POSTGRES_USER} "
            f"password={self.POSTGRES_PASSWORD}"
        )

    @property
    def buckets(self) -> dict[str, str]:
        """Mapa canônico de camadas para nomes de buckets."""
        return {
            "bronze": self.MINIO_BUCKET_BRONZE,
            "silver": self.MINIO_BUCKET_SILVER,
            "gold": self.MINIO_BUCKET_GOLD,
            "artifacts": self.MINIO_BUCKET_ARTIFACTS,
        }

    @property
    def databricks_bronze_volume_path(self) -> str:
        """Retorna o caminho POSIX canônico do Unity Catalog Volume Bronze."""
        return (
            f"/Volumes/{self.DATABRICKS_CATALOG}/"
            f"{self.DATABRICKS_SCHEMA_BRONZE}/{self.DATABRICKS_VOLUME_BRONZE}"
        )

    def load_app_yaml(self) -> AppYamlConfig:
        """Carrega e valida config/app.yaml a partir de TUPAN_CONFIG_DIR."""
        yaml_path = self.TUPAN_CONFIG_DIR / "app.yaml"
        if not yaml_path.exists():
            return AppYamlConfig()
        raw: dict[str, Any] = yaml.safe_load(yaml_path.read_text(encoding="utf-8")) or {}
        app_section = raw.get("app", {})
        compute_section = raw.get("compute", {})
        cloud_section = raw.get("cloud_adapters", {})
        ingestion_section = raw.get("ingestion", {})
        return AppYamlConfig(
            name=app_section.get("name", "tupan-energy-platform"),
            version=app_section.get("version", "0.1.0"),
            default_timezone=app_section.get("default_timezone", "UTC"),
            source_reference_timezone=app_section.get(
                "source_reference_timezone", "America/Sao_Paulo"
            ),
            duckdb=DuckDBConfig(**compute_section.get("duckdb", {})),
            databricks_free=DatabricksAdapterConfig(
                **cloud_section.get("databricks_free", {})
            ),
            ingestion=IngestionDefaults(**ingestion_section),
        )


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    """Retorna instância singleton cacheada de Settings."""
    return Settings()
