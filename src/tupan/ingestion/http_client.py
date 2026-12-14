"""Cliente HTTP resiliente com timeout configurável, retry exponencial e streaming."""

from __future__ import annotations

import hashlib
import time
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import httpx

from tupan.common.logging import get_logger

logger = get_logger(__name__)

_RETRYABLE_STATUS_CODES = frozenset({429, 500, 502, 503, 504})
_STREAM_CHUNK_BYTES = 1024 * 1024


class HttpDownloadError(RuntimeError):
    """Erro terminal ao consultar ou baixar recurso externo após esgotar retries."""


@dataclass(frozen=True)
class DownloadArtifact:
    """Metadados de um arquivo baixado por streaming para disco."""

    url: str
    file_path: Path
    size_bytes: int
    checksum_sha256: str
    content_type: str


class ResilientHttpClient:
    """Cliente HTTP baseado em httpx com backoff exponencial determinístico."""

    def __init__(
        self,
        *,
        timeout_seconds: float = 45.0,
        max_retries: int = 4,
        backoff_base_seconds: float = 2.0,
        backoff_max_seconds: float = 60.0,
        sleep_fn: Callable[[float], None] = time.sleep,
        transport: httpx.BaseTransport | None = None,
    ) -> None:
        self._timeout = httpx.Timeout(timeout_seconds, connect=min(15.0, timeout_seconds))
        self._max_retries = max_retries
        self._backoff_base = backoff_base_seconds
        self._backoff_max = backoff_max_seconds
        self._sleep = sleep_fn
        self._client = httpx.Client(
            timeout=self._timeout,
            follow_redirects=True,
            headers={"User-Agent": "TUPAN-Energy-Platform/0.2.0 (DataEngineering)"},
            transport=transport,
        )

    def close(self) -> None:
        """Encerra pool de conexões HTTP."""
        self._client.close()

    def __enter__(self) -> ResilientHttpClient:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    def _compute_backoff(self, attempt: int) -> float:
        return min(self._backoff_max, self._backoff_base * float(2**attempt))

    def get_json(self, url: str, params: dict[str, Any] | None = None) -> dict[str, Any]:
        """Executa GET JSON com retry automático em falhas transitórias."""
        last_error: Exception | None = None
        for attempt in range(self._max_retries + 1):
            try:
                response = self._client.get(url, params=params)
                if response.status_code in _RETRYABLE_STATUS_CODES:
                    raise httpx.HTTPStatusError(
                        f"HTTP transitório {response.status_code} em {url}",
                        request=response.request,
                        response=response,
                    )
                response.raise_for_status()
                payload: dict[str, Any] = response.json()
                return payload
            except httpx.HTTPStatusError as exc:
                last_error = exc
                if exc.response.status_code not in _RETRYABLE_STATUS_CODES:
                    raise HttpDownloadError(
                        f"HTTP {exc.response.status_code} não recuperável em {url}"
                    ) from exc
            except (httpx.TimeoutException, httpx.NetworkError) as exc:
                last_error = exc

            if attempt < self._max_retries:
                delay = self._compute_backoff(attempt)
                logger.warning(
                    "Tentativa %d/%d falhou para %s; retry em %.1fs",
                    attempt + 1,
                    self._max_retries,
                    url,
                    delay,
                )
                self._sleep(delay)

        raise HttpDownloadError(
            f"Falha ao obter JSON de {url} após {self._max_retries + 1} "
            f"tentativas: {last_error}"
        ) from last_error

    def download_to_file(self, url: str, dest_path: Path) -> DownloadArtifact:
        """Baixa recurso por streaming para disco calculando SHA-256 incremental."""
        dest_path.parent.mkdir(parents=True, exist_ok=True)
        last_error: Exception | None = None

        for attempt in range(self._max_retries + 1):
            digest = hashlib.sha256()
            total_bytes = 0
            try:
                with self._client.stream("GET", url) as response:
                    if response.status_code in _RETRYABLE_STATUS_CODES:
                        raise httpx.HTTPStatusError(
                            f"HTTP transitório {response.status_code} em {url}",
                            request=response.request,
                            response=response,
                        )
                    response.raise_for_status()
                    content_type = response.headers.get(
                        "content-type", "application/octet-stream"
                    )
                    with dest_path.open("wb") as handle:
                        for chunk in response.iter_bytes(chunk_size=_STREAM_CHUNK_BYTES):
                            handle.write(chunk)
                            digest.update(chunk)
                            total_bytes += len(chunk)

                return DownloadArtifact(
                    url=url,
                    file_path=dest_path,
                    size_bytes=total_bytes,
                    checksum_sha256=digest.hexdigest(),
                    content_type=content_type,
                )
            except httpx.HTTPStatusError as exc:
                last_error = exc
                if exc.response.status_code not in _RETRYABLE_STATUS_CODES:
                    raise HttpDownloadError(
                        f"HTTP {exc.response.status_code} não recuperável ao baixar {url}"
                    ) from exc
            except (httpx.TimeoutException, httpx.NetworkError) as exc:
                last_error = exc

            if dest_path.exists():
                dest_path.unlink()

            if attempt < self._max_retries:
                delay = self._compute_backoff(attempt)
                logger.warning(
                    "Download %d/%d falhou para %s; retry em %.1fs",
                    attempt + 1,
                    self._max_retries,
                    url,
                    delay,
                )
                self._sleep(delay)

        raise HttpDownloadError(
            f"Falha ao baixar {url} após {self._max_retries + 1} tentativas: {last_error}"
        ) from last_error
