#!/usr/bin/env bash
set -euo pipefail

# Cria de forma idempotente o usuário e o banco de dados dedicados ao Airflow
# (orquestração prevista para a Fase 4), evitando recriação de volumes no futuro.

psql -v ON_ERROR_STOP=1 --username "${POSTGRES_USER}" --dbname "${POSTGRES_DB}" <<EOSQL
DO \$\$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = '${AIRFLOW_DB_USER}') THEN
        EXECUTE format('CREATE ROLE %I WITH LOGIN PASSWORD %L', '${AIRFLOW_DB_USER}', '${AIRFLOW_DB_PASSWORD}');
    END IF;
END
\$\$;

SELECT format('CREATE DATABASE %I OWNER %I', '${AIRFLOW_DB_NAME}', '${AIRFLOW_DB_USER}')
WHERE NOT EXISTS (SELECT 1 FROM pg_database WHERE datname = '${AIRFLOW_DB_NAME}')\gexec
EOSQL
