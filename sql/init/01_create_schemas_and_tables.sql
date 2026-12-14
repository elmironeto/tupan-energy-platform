-- =============================================================================
-- TUPAN — Energy Intelligence Platform
-- Inicialização idempotente de schemas e tabelas operacionais no PostgreSQL.
-- Todos os timestamps são armazenados em TIMESTAMPTZ (UTC).
-- =============================================================================

CREATE EXTENSION IF NOT EXISTS pgcrypto;

CREATE SCHEMA IF NOT EXISTS metadata;
CREATE SCHEMA IF NOT EXISTS quality;
CREATE SCHEMA IF NOT EXISTS catalog;

-- 1. Registro de execuções de pipelines (rastreamento e observabilidade)
CREATE TABLE IF NOT EXISTS metadata.pipeline_runs (
    run_id            UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    pipeline_name     VARCHAR(120) NOT NULL,
    stage             VARCHAR(40)  NOT NULL CHECK (
        stage IN (
            'ingestion', 'bronze', 'silver', 'gold',
            'quality', 'streaming', 'backfill', 'cloud_sync'
        )
    ),
    source_name       VARCHAR(80)  NOT NULL,
    dataset_name      VARCHAR(120) NOT NULL,
    status            VARCHAR(30)  NOT NULL CHECK (
        status IN ('running', 'succeeded', 'failed', 'partial_success')
    ),
    started_at        TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    finished_at       TIMESTAMPTZ,
    records_read      BIGINT       NOT NULL DEFAULT 0 CHECK (records_read >= 0),
    records_written   BIGINT       NOT NULL DEFAULT 0 CHECK (records_written >= 0),
    records_rejected  BIGINT       NOT NULL DEFAULT 0 CHECK (records_rejected >= 0),
    parameters        JSONB        NOT NULL DEFAULT '{}'::jsonb,
    error_message     TEXT,
    created_at        TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_pipeline_runs_lookup
    ON metadata.pipeline_runs (pipeline_name, source_name, started_at DESC);

-- 2. Controle de checkpoints e ingestão incremental / backfill
CREATE TABLE IF NOT EXISTS metadata.ingestion_checkpoints (
    source_name       VARCHAR(80)  NOT NULL,
    dataset_name      VARCHAR(120) NOT NULL,
    partition_key     VARCHAR(120) NOT NULL,
    watermark_value   VARCHAR(120) NOT NULL,
    last_run_id       UUID         REFERENCES metadata.pipeline_runs(run_id) ON DELETE SET NULL,
    status            VARCHAR(30)  NOT NULL CHECK (status IN ('completed', 'failed', 'reprocessing')),
    updated_at        TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    PRIMARY KEY (source_name, dataset_name, partition_key)
);

-- 3. Linhagem e registro de artefatos no Object Storage (MinIO / S3 / UC Volumes)
CREATE TABLE IF NOT EXISTS metadata.data_lineage (
    lineage_id        UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    run_id            UUID         NOT NULL REFERENCES metadata.pipeline_runs(run_id) ON DELETE CASCADE,
    source_name       VARCHAR(80)  NOT NULL,
    dataset_name      VARCHAR(120) NOT NULL,
    layer             VARCHAR(20)  NOT NULL CHECK (layer IN ('bronze', 'silver', 'gold')),
    object_uri        TEXT         NOT NULL,
    file_format       VARCHAR(20)  NOT NULL CHECK (file_format IN ('csv', 'json', 'zip', 'parquet', 'delta')),
    schema_version    VARCHAR(30)  NOT NULL,
    row_count         BIGINT       NOT NULL DEFAULT 0 CHECK (row_count >= 0),
    file_size_bytes   BIGINT       NOT NULL DEFAULT 0 CHECK (file_size_bytes >= 0),
    checksum_sha256   CHAR(64)     NOT NULL,
    is_synthetic      BOOLEAN      NOT NULL DEFAULT FALSE,
    ingested_at       TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_data_lineage_dataset_layer
    ON metadata.data_lineage (source_name, dataset_name, layer, ingested_at DESC);

-- 4. Resultados de validação de qualidade de dados
CREATE TABLE IF NOT EXISTS quality.check_results (
    check_id          UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    run_id            UUID         NOT NULL REFERENCES metadata.pipeline_runs(run_id) ON DELETE CASCADE,
    dataset_name      VARCHAR(120) NOT NULL,
    layer             VARCHAR(20)  NOT NULL CHECK (layer IN ('bronze', 'silver', 'gold')),
    rule_name         VARCHAR(120) NOT NULL,
    severity          VARCHAR(20)  NOT NULL CHECK (severity IN ('critical', 'error', 'warning')),
    passed            BOOLEAN      NOT NULL,
    failed_rows       BIGINT       NOT NULL DEFAULT 0 CHECK (failed_rows >= 0),
    total_rows        BIGINT       NOT NULL DEFAULT 0 CHECK (total_rows >= 0),
    details           JSONB        NOT NULL DEFAULT '{}'::jsonb,
    executed_at       TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_quality_results_run
    ON quality.check_results (run_id, passed);

-- 5. Catálogo auxiliar de fontes configuradas
CREATE TABLE IF NOT EXISTS catalog.data_sources (
    source_name       VARCHAR(80)  PRIMARY KEY,
    display_name      VARCHAR(200) NOT NULL,
    portal_url        TEXT         NOT NULL,
    is_active         BOOLEAN      NOT NULL DEFAULT TRUE,
    notes             TEXT,
    updated_at        TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

INSERT INTO catalog.data_sources (source_name, display_name, portal_url, notes)
VALUES
    ('ons', 'Operador Nacional do Sistema Elétrico (ONS)', 'https://dados.ons.org.br/', 'Geração por usina e fator de capacidade eólico/solar.'),
    ('aneel_siga', 'ANEEL — SIGA', 'https://dadosabertos.aneel.gov.br/pt_BR/dataset/siga-sistema-de-informacoes-de-geracao-da-aneel', 'Cadastro de usinas e empreendimentos de geração.'),
    ('inmet', 'Instituto Nacional de Meteorologia (INMET)', 'https://portal.inmet.gov.br/dadoshistoricos', 'Séries históricas meteorológicas de estações.'),
    ('era5_copernicus', 'ECMWF ERA5 / Copernicus CDS', 'https://cds.climate.copernicus.eu/', 'Reanálise climática global (requer credencial CDS).'),
    ('ana', 'Agência Nacional de Águas (ANA)', 'https://www.gov.br/ana/', 'Dados hidrológicos e bacias hidrográficas.')
ON CONFLICT (source_name) DO NOTHING;
