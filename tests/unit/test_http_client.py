"""Testes unitários para retry com backoff exponencial e streaming HTTP."""

from __future__ import annotations

import hashlib
from pathlib import Path

import httpx
import pytest

from tupan.ingestion.http_client import HttpDownloadError, ResilientHttpClient


@pytest.mark.unit
def test_http_client_retries_on_503_with_exponential_backoff(tmp_path: Path) -> None:
    attempts = {"count": 0}
    sleeps: list[float] = []

    def handler(request: httpx.Request) -> httpx.Response:
        del request
        attempts["count"] += 1
        if attempts["count"] < 3:
            return httpx.Response(503, text="Service Unavailable")
        return httpx.Response(200, content=b"dados-ok-ons")

    transport = httpx.MockTransport(handler)
    with ResilientHttpClient(
        max_retries=3,
        backoff_base_seconds=1.0,
        sleep_fn=sleeps.append,
        transport=transport,
    ) as client:
        artifact = client.download_to_file(
            "https://example.org/file.parquet",
            tmp_path / "f.bin",
        )

    assert attempts["count"] == 3
    assert sleeps == [1.0, 2.0]
    assert artifact.size_bytes == len(b"dados-ok-ons")
    assert artifact.checksum_sha256 == hashlib.sha256(b"dados-ok-ons").hexdigest()


@pytest.mark.unit
def test_http_client_fails_fast_on_404(tmp_path: Path) -> None:
    sleeps: list[float] = []

    def handler(request: httpx.Request) -> httpx.Response:
        del request
        return httpx.Response(404, text="Not Found")

    with (
        ResilientHttpClient(
            max_retries=3,
            sleep_fn=sleeps.append,
            transport=httpx.MockTransport(handler),
        ) as client,
        pytest.raises(HttpDownloadError, match="404"),
    ):
        client.download_to_file("https://example.org/missing.csv", tmp_path / "missing.csv")

    assert sleeps == []
