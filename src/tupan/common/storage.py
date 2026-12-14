"""Cliente S3 agnóstico de nuvem (MinIO local ou Object Storage S3 compatível)."""

from __future__ import annotations

import hashlib
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import boto3
from botocore.client import BaseClient
from botocore.config import Config as BotoConfig
from botocore.exceptions import ClientError

from tupan.common.config import Settings
from tupan.common.logging import get_logger

logger = get_logger(__name__)

_HASH_CHUNK_BYTES = 1024 * 1024


@dataclass(frozen=True)
class StoredObjectMetadata:
    """Metadados imutáveis de um objeto gravado no Object Storage."""

    bucket: str
    key: str
    uri: str
    size_bytes: int
    checksum_sha256: str


def compute_file_sha256(file_path: Path) -> str:
    """Calcula SHA-256 de um arquivo em disco via streaming de baixo consumo de RAM."""
    digest = hashlib.sha256()
    with file_path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(_HASH_CHUNK_BYTES), b""):
            digest.update(chunk)
    return digest.hexdigest()


class ObjectStorageClient:
    """Wrapper S3 padronizado com cálculo automático de integridade SHA-256."""

    def __init__(self, settings: Settings) -> None:
        self._settings = settings
        self._client: BaseClient = boto3.client(
            "s3",
            endpoint_url=settings.MINIO_ENDPOINT_URL,
            aws_access_key_id=settings.MINIO_APP_ACCESS_KEY,
            aws_secret_access_key=settings.MINIO_APP_SECRET_KEY,
            region_name=settings.MINIO_REGION,
            use_ssl=settings.MINIO_USE_SSL,
            config=BotoConfig(
                signature_version="s3v4",
                s3={"addressing_style": "path"},
                connect_timeout=10,
                read_timeout=60,
                retries={"max_attempts": 3, "mode": "standard"},
            ),
        )

    def bucket_exists(self, bucket_name: str) -> bool:
        """Verifica se o bucket informado existe e está acessível ao usuário atual."""
        try:
            self._client.head_bucket(Bucket=bucket_name)
            return True
        except ClientError:
            return False

    def object_exists(self, *, bucket: str, key: str) -> bool:
        """Verifica existência de uma chave específica sem baixar o corpo."""
        try:
            self._client.head_object(Bucket=bucket, Key=key)
            return True
        except ClientError:
            return False

    def healthcheck(self) -> dict[str, bool]:
        """Verifica acessibilidade de todos os buckets canônicos da arquitetura."""
        return {
            layer: self.bucket_exists(bucket)
            for layer, bucket in self._settings.buckets.items()
        }

    def put_bytes(
        self,
        *,
        bucket: str,
        key: str,
        data: bytes,
        content_type: str = "application/octet-stream",
        metadata: dict[str, str] | None = None,
    ) -> StoredObjectMetadata:
        """Persiste bytes no bucket alvo com checksum SHA-256 nos metadados."""
        checksum = hashlib.sha256(data).hexdigest()
        obj_metadata = {"sha256": checksum, **(metadata or {})}
        self._client.put_object(
            Bucket=bucket,
            Key=key,
            Body=data,
            ContentType=content_type,
            Metadata=obj_metadata,
        )
        uri = f"s3://{bucket}/{key}"
        logger.info("Objeto persistido em %s (%d bytes)", uri, len(data))
        return StoredObjectMetadata(
            bucket=bucket,
            key=key,
            uri=uri,
            size_bytes=len(data),
            checksum_sha256=checksum,
        )

    def put_file(
        self,
        *,
        bucket: str,
        key: str,
        file_path: Path,
        content_type: str = "application/octet-stream",
        metadata: dict[str, str] | None = None,
        checksum_sha256: str | None = None,
    ) -> StoredObjectMetadata:
        """Envia arquivo em disco por streaming/multipart sem carregar tudo em RAM."""
        checksum = checksum_sha256 or compute_file_sha256(file_path)
        size_bytes = file_path.stat().st_size
        obj_metadata = {"sha256": checksum, **(metadata or {})}
        self._client.upload_file(
            Filename=str(file_path),
            Bucket=bucket,
            Key=key,
            ExtraArgs={
                "ContentType": content_type,
                "Metadata": obj_metadata,
            },
        )
        uri = f"s3://{bucket}/{key}"
        logger.info("Arquivo persistido em %s (%d bytes)", uri, size_bytes)
        return StoredObjectMetadata(
            bucket=bucket,
            key=key,
            uri=uri,
            size_bytes=size_bytes,
            checksum_sha256=checksum,
        )

    def download_file(self, *, bucket: str, key: str, dest_path: Path) -> Path:
        """Baixa objeto S3/MinIO por streaming diretamente para arquivo local."""
        dest_path.parent.mkdir(parents=True, exist_ok=True)
        self._client.download_file(
            Bucket=bucket,
            Key=key,
            Filename=str(dest_path),
        )
        logger.info("Objeto baixado de s3://%s/%s para %s", bucket, key, dest_path)
        return dest_path

    def get_bytes(self, *, bucket: str, key: str) -> bytes:
        """Lê o conteúdo completo de um objeto em bytes."""
        response: dict[str, Any] = self._client.get_object(Bucket=bucket, Key=key)
        body: bytes = response["Body"].read()
        return body

    def delete_object(self, *, bucket: str, key: str) -> None:
        """Remove um objeto específico (uso controlado em limpeza ou testes)."""
        self._client.delete_object(Bucket=bucket, Key=key)
