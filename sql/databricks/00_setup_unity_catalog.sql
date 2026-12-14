-- =============================================================================
-- TUPAN — Energy Intelligence Platform
-- Bootstrap idempotente de governança no Databricks Free Edition (Unity Catalog).
-- Execute no SQL Editor do workspace Databricks Free Edition antes do primeiro sync.
-- Nota: Caso a criação de novos catálogos seja restrita ao catálogo padrão
-- (ex.: workspace), substitua 'tupan' pelo catálogo habilitado no workspace.
-- =============================================================================

CREATE CATALOG IF NOT EXISTS tupan
COMMENT 'TUPAN Energy Intelligence Platform — Lakehouse Medallion (Adapter Opcional)';

USE CATALOG tupan;

CREATE SCHEMA IF NOT EXISTS bronze
COMMENT 'Camada Bronze: landing de arquivos Parquet brutos e tabelas de ingestão sem perda.';

CREATE SCHEMA IF NOT EXISTS silver
COMMENT 'Camada Silver: dados normalizados em UTC, validados, deduplicados e tipados em Delta Lake.';

CREATE SCHEMA IF NOT EXISTS gold
COMMENT 'Camada Gold: modelo dimensional (dim_* e fact_*) para inteligência energética.';

CREATE VOLUME IF NOT EXISTS tupan.bronze.landing
COMMENT 'Landing governado para partições Parquet sincronizadas via tupan.processing.databricks_sync.';

CREATE TABLE IF NOT EXISTS tupan.bronze.sync_audit_log (
    run_id           STRING    NOT NULL,
    source_name      STRING    NOT NULL,
    dataset_name     STRING    NOT NULL,
    minio_uri        STRING    NOT NULL,
    volume_path      STRING    NOT NULL,
    checksum_sha256  STRING    NOT NULL,
    file_size_bytes  BIGINT    NOT NULL,
    is_synthetic     BOOLEAN   NOT NULL,
    synced_at_utc    TIMESTAMP NOT NULL
)
USING DELTA
COMMENT 'Registro de integridade e origem dos arquivos Parquet sincronizados do ambiente local.';
