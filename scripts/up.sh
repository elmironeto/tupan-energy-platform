#!/usr/bin/env bash
set -euo pipefail

PROFILE="${1:-core}"

if [ ! -f .env ]; then
    echo "[ERRO] Arquivo .env não encontrado. Execute './scripts/bootstrap.sh' primeiro." >&2
    exit 1
fi

if grep -q "CHANGE_ME_" .env; then
    echo "[ERRO] Existem credenciais placeholder (CHANGE_ME_*) no arquivo .env. Substitua-as antes de iniciar." >&2
    exit 1
fi

echo "[up] Validando configuração do Docker Compose para o perfil '${PROFILE}'..."
docker compose --profile "${PROFILE}" config --quiet

echo "[up] Iniciando serviços do perfil '${PROFILE}'..."
docker compose --profile "${PROFILE}" up -d

echo "[up] Aguardando verificação de saúde..."
./scripts/healthcheck.sh
