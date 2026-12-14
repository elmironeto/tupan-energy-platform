#!/usr/bin/env bash
set -euo pipefail

echo "[bootstrap] Verificando pré-requisitos no ambiente Linux..."

for cmd in docker python3.11; do
    if ! command -v "${cmd}" >/dev/null 2>&1; then
        echo "[ERRO] Comando obrigatório não encontrado: ${cmd}" >&2
        exit 1
    fi
done

if ! docker compose version >/dev/null 2>&1; then
    echo "[ERRO] Docker Compose v2 (plugin 'docker compose') não encontrado." >&2
    exit 1
fi

echo "[bootstrap] Garantindo estrutura de diretórios locais..."
mkdir -p \
    data/bronze data/silver data/gold data/samples \
    backups logs \
    infra/docker infra/kafka infra/prometheus infra/grafana \
    dags \
    src/tupan/ingestion src/tupan/processing src/tupan/streaming \
    src/tupan/quality src/tupan/analytics src/tupan/api \
    dbt/models/staging dbt/models/intermediate dbt/models/marts \
    sql/schemas sql/marts sql/databricks \
    tests/data_quality \
    docs/architecture/adr docs/data_dictionary docs/runbooks docs/diagrams

touch data/samples/.gitkeep

echo "[bootstrap] Ajustando permissões de execução em scripts..."
chmod +x scripts/*.sh infra/postgres/init/*.sh infra/minio/*.sh

if [ ! -f .env ]; then
    cp .env.example .env
    chmod 600 .env
    echo "[bootstrap] Arquivo .env criado a partir de .env.example."
    echo "[AVISO] Edite o arquivo .env e substitua TODOS os valores CHANGE_ME_* antes de subir os containers."
else
    echo "[bootstrap] Arquivo .env já existe; preservado sem alterações."
fi

echo "[bootstrap] Concluído com sucesso."
