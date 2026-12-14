#!/usr/bin/env bash
set -euo pipefail

BACKUP_DIR="${1:-}"

if [ -z "${BACKUP_DIR}" ] || [ ! -d "${BACKUP_DIR}" ]; then
    echo "Uso: $0 backups/YYYYMMDD_HHMMSS" >&2
    exit 1
fi

if [ ! -f .env ]; then
    echo "[ERRO] Arquivo .env não encontrado." >&2
    exit 1
fi

set -a
# shellcheck disable=SC1091
source .env
set +a

echo "[restore] Verificando integridade SHA-256 do backup..."
(cd "${BACKUP_DIR}" && sha256sum -c SHA256SUMS)

echo "[AVISO] A restauração sobrescreverá dados atuais no PostgreSQL e nos buckets MinIO."
read -r -p "Digite 'RESTAURAR' para continuar: " CONFIRM
if [ "${CONFIRM}" != "RESTAURAR" ]; then
    echo "[restore] Operação cancelada."
    exit 1
fi

DUMP_FILE="${BACKUP_DIR}/postgres/${POSTGRES_DB}.dump"
if [ -f "${DUMP_FILE}" ]; then
    echo "[restore] Restaurando PostgreSQL a partir de ${DUMP_FILE}..."
    docker exec -i tupan-postgres pg_restore \
        -U "${POSTGRES_USER}" \
        -d "${POSTGRES_DB}" \
        --clean --if-exists \
        < "${DUMP_FILE}"
fi

for bucket in "${MINIO_BUCKET_BRONZE}" "${MINIO_BUCKET_SILVER}" "${MINIO_BUCKET_GOLD}" "${MINIO_BUCKET_ARTIFACTS}"; do
    if [ -d "${BACKUP_DIR}/minio/${bucket}" ]; then
        echo "[restore] Restaurando bucket ${bucket}..."
        docker run --rm \
            --network tupan_net \
            -v "$(pwd)/${BACKUP_DIR}/minio/${bucket}:/backup:ro" \
            --entrypoint /bin/sh \
            tupan-mc:RELEASE.2024-01-16T16-06-34Z \
            -c "mc alias set dst http://minio:9000 '${MINIO_ROOT_USER}' '${MINIO_ROOT_PASSWORD}' >/dev/null && mc mirror --overwrite /backup dst/${bucket}"
    fi
done

echo "[restore] Restauração concluída com sucesso."
