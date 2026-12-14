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

MAX_ATTEMPTS=20
SLEEP_SECONDS=3

wait_for_healthy() {
    local container_name="$1"
    local attempt=1
    while [ "${attempt}" -le "${MAX_ATTEMPTS}" ]; do
        status="$(docker inspect --format='{{.State.Health.Status}}' "${container_name}" 2>/dev/null || echo "missing")"
        if [ "${status}" = "healthy" ]; then
            echo "[OK] ${container_name}: healthy"
            return 0
        fi
        echo "[healthcheck] Aguardando ${container_name} (status=${status}, tentativa ${attempt}/${MAX_ATTEMPTS})..."
        sleep "${SLEEP_SECONDS}"
        attempt=$((attempt + 1))
    done
    echo "[ERRO] ${container_name} não atingiu estado healthy." >&2
    return 1
}

wait_for_healthy "tupan-postgres"
wait_for_healthy "tupan-minio"

echo "[healthcheck] Validando schemas no PostgreSQL..."
docker exec tupan-postgres psql -U "${POSTGRES_USER}" -d "${POSTGRES_DB}" -tAc \
    "SELECT count(*) FROM information_schema.schemata WHERE schema_name IN ('metadata','quality','catalog');" | grep -q "^3$"
echo "[OK] PostgreSQL: schemas metadata, quality e catalog presentes."

echo "[healthcheck] Validando endpoint de saúde do MinIO..."
curl -sf "http://127.0.0.1:${MINIO_API_PORT:-9000}/minio/health/live" >/dev/null
echo "[OK] MinIO: endpoint /minio/health/live respondendo em 127.0.0.1:${MINIO_API_PORT:-9000}."

echo "[healthcheck] Verificando conclusão do minio-init..."
init_exit="$(docker inspect --format='{{.State.ExitCode}}' tupan-minio-init 2>/dev/null || echo "1")"
if [ "${init_exit}" != "0" ]; then
    echo "[ERRO] tupan-minio-init finalizou com código ${init_exit}. Verifique 'docker logs tupan-minio-init'." >&2
    exit 1
fi
echo "[OK] tupan-minio-init: buckets e política IAM provisionados."
