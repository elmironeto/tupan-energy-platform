"""Testes unitários para logging JSON, run_id e redação de credenciais."""

from __future__ import annotations

import json
import logging

import pytest

from tupan.common.logging import JsonFormatter, SensitiveDataFilter, set_run_id


@pytest.mark.unit
def test_json_formatter_includes_utc_timestamp_and_run_id() -> None:
    set_run_id("run-12345")
    formatter = JsonFormatter()
    record = logging.LogRecord(
        name="tupan.test",
        level=logging.INFO,
        pathname=__file__,
        lineno=10,
        msg="Pipeline iniciado",
        args=(),
        exc_info=None,
    )
    rendered = json.loads(formatter.format(record))
    assert rendered["run_id"] == "run-12345"
    assert rendered["level"] == "INFO"
    assert rendered["message"] == "Pipeline iniciado"
    assert rendered["timestamp_utc"].endswith("+00:00")


@pytest.mark.unit
def test_sensitive_data_filter_redacts_secrets() -> None:
    flt = SensitiveDataFilter()
    record = logging.LogRecord(
        name="tupan.security",
        level=logging.INFO,
        pathname=__file__,
        lineno=20,
        msg="Conectando com password=SuperSecret123 e token:abc987xyz",
        args=(),
        exc_info=None,
    )
    flt.filter(record)
    assert "SuperSecret123" not in record.getMessage()
    assert "abc987xyz" not in record.getMessage()
    assert "***REDACTED***" in record.getMessage()
