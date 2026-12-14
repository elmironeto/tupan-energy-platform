#!/bin/sh
set -eu

echo "[minio-init] Aguardando disponibilidade de ${MINIO_INTERNAL_URL}..."
ATTEMPT=1
MAX_ATTEMPTS=20
until mc alias set tupan_local "${MINIO_INTERNAL_URL}" "${MINIO_ROOT_USER}" "${MINIO_ROOT_PASSWORD}" >/dev/null 2>&1; do
    if [ "${ATTEMPT}" -ge "${MAX_ATTEMPTS}" ]; then
        echo "[ERRO] MinIO não respondeu em ${MINIO_INTERNAL_URL} após ${MAX_ATTEMPTS} tentativas." >&2
        exit 1
    fi
    echo "[minio-init] Tentativa ${ATTEMPT}/${MAX_ATTEMPTS} falhou; aguardando 2s..."
    ATTEMPT=$((ATTEMPT + 1))
    sleep 2
done

for bucket in \
    "${MINIO_BUCKET_BRONZE}" \
    "${MINIO_BUCKET_SILVER}" \
    "${MINIO_BUCKET_GOLD}" \
    "${MINIO_BUCKET_ARTIFACTS}"; do
    echo "[minio-init] Garantindo existência do bucket: ${bucket}"
    mc mb --ignore-existing "tupan_local/${bucket}"
done

echo "[minio-init] Habilitando versionamento no bucket Bronze: ${MINIO_BUCKET_BRONZE}"
mc version enable "tupan_local/${MINIO_BUCKET_BRONZE}"

POLICY_FILE="/tmp/tupan-app-rw.json"
cat <<POLICY > "${POLICY_FILE}"
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": ["s3:ListBucket", "s3:GetBucketLocation"],
      "Resource": [
        "arn:aws:s3:::${MINIO_BUCKET_BRONZE}",
        "arn:aws:s3:::${MINIO_BUCKET_SILVER}",
        "arn:aws:s3:::${MINIO_BUCKET_GOLD}",
        "arn:aws:s3:::${MINIO_BUCKET_ARTIFACTS}"
      ]
    },
    {
      "Effect": "Allow",
      "Action": [
        "s3:GetObject",
        "s3:PutObject",
        "s3:DeleteObject",
        "s3:AbortMultipartUpload",
        "s3:ListMultipartUploadParts"
      ],
      "Resource": [
        "arn:aws:s3:::${MINIO_BUCKET_BRONZE}/*",
        "arn:aws:s3:::${MINIO_BUCKET_SILVER}/*",
        "arn:aws:s3:::${MINIO_BUCKET_GOLD}/*",
        "arn:aws:s3:::${MINIO_BUCKET_ARTIFACTS}/*"
      ]
    }
  ]
}
POLICY

echo "[minio-init] Aplicando política IAM tupan-app-rw..."
mc admin policy create tupan_local tupan-app-rw "${POLICY_FILE}"

echo "[minio-init] Provisionando usuário de aplicação ${MINIO_APP_ACCESS_KEY}..."
mc admin user add tupan_local "${MINIO_APP_ACCESS_KEY}" "${MINIO_APP_SECRET_KEY}"
if ! mc admin user info tupan_local "${MINIO_APP_ACCESS_KEY}" 2>/dev/null | grep -q "tupan-app-rw"; then
    mc admin policy attach tupan_local tupan-app-rw --user "${MINIO_APP_ACCESS_KEY}"
fi

rm -f "${POLICY_FILE}"
echo "[minio-init] Provisionamento concluído com sucesso."
