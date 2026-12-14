#!/usr/bin/env bash
set -euo pipefail

if [ ! -f .env ]; then
    echo "[ERRO] Arquivo .env não encontrado." >&2
    exit 1
fi

set -a
# shellcheck disable=SC1091
source .env
set +a

TIMESTAMP="$(date -u +%Y%m%d_%H%M%S)"
BACKUP_DIR="backups/${TIMESTAMP}"
mkdir -p "${BACKUP_DIR}/postgres" "${BACKUP_DIR}/minio"

echo "[backup] Exportando banco PostgreSQL '${POSTGRES_DB}'..."
docker exec tupan-postgres pg_dump \
    -U "${POSTGRES_USER}" \
    -d "${POSTGRES_DB}" \
    --format=custom \
    --compress=6 \
    > "${BACKUP_DIR}/postgres/${POSTGRES_DB}.dump"

echo "[backup] Espelhando buckets MinIO..."
for bucket in "${MINIO_BUCKET_BRONZE}" "${MINIO_BUCKET_SILVER}" "${MINIO_BUCKET_GOLD}" "${MINIO_BUCKET_ARTIFACTS}"; do
    mkdir -p "${BACKUP_DIR}/minio/${bucket}"
    docker run --rm \
        --network tupan_net \
        -v "$(pwd)/${BACKUP_DIR}/minio/${bucket}:/backup" \
        --entrypoint /bin/sh \
        tupan-mc:RELEASE.2024-01-16T16-06-34Z \
        -c "mc alias set src http://minio:9000 '${MINIO_ROOT_USER}' '${MINIO_ROOT_PASSWORD}' >/dev/null && mc mirror --overwrite src/${bucket} /backup"
done

echo "[backup] Gerando manifesto de integridade SHA-256..."
(cd "${BACKUP_DIR}" && find . -type f ! -name "SHA256SUMS" -exec sha256sum {} + > SHA256SUMS)

echo "[backup] Backup concluído em: ${BACKUP_DIR}"
