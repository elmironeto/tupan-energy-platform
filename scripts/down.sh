#!/usr/bin/env bash
set -euo pipefail

REMOVE_VOLUMES="${1:-}"

if [ "${REMOVE_VOLUMES}" = "--volumes" ]; then
    echo "[AVISO] Esta ação apagará TODOS os volumes persistentes (PostgreSQL e MinIO)."
    read -r -p "Digite 'DESTRUIR' para confirmar: " CONFIRM
    if [ "${CONFIRM}" != "DESTRUIR" ]; then
        echo "[down] Operação cancelada."
        exit 1
    fi
    docker compose --profile core down -v
    echo "[down] Serviços encerrados e volumes removidos."
else
    docker compose --profile core down
    echo "[down] Serviços encerrados. Volumes persistentes preservados."
fi
