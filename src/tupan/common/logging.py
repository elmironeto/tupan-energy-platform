"""Logging estruturado em JSON com correlação por run_id e redação de segredos."""

from __future__ import annotations

import contextvars
import json
import logging
import logging.config
import re
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import yaml

_RUN_ID_CTX: contextvars.ContextVar[str] = contextvars.ContextVar("tupan_run_id", default="-")

_SENSITIVE_PATTERN = re.compile(
    r"(?i)(password|passwd|secret|token|api_key|access_key|authorization)\s*([=:])\s*([^\s,;\"']+)"
)


def set_run_id(run_id: str) -> None:
    """Associa um identificador de execução ao contexto atual de logs."""
    _RUN_ID_CTX.set(run_id)


def get_run_id() -> str:
    """Obtém o run_id ativo no contexto atual."""
    return _RUN_ID_CTX.get()


class SensitiveDataFilter(logging.Filter):
    """Mascara credenciais acidentais em mensagens de log antes da emissão."""

    def filter(self, record: logging.LogRecord) -> bool:
        if isinstance(record.msg, str):
            record.msg = _SENSITIVE_PATTERN.sub(r"\1\2***REDACTED***", record.msg)
        if record.args:
            redacted_args: list[Any] = []
            args_tuple = record.args if isinstance(record.args, tuple) else (record.args,)
            for arg in args_tuple:
                if isinstance(arg, str):
                    redacted_args.append(_SENSITIVE_PATTERN.sub(r"\1\2***REDACTED***", arg))
                else:
                    redacted_args.append(arg)
            record.args = tuple(redacted_args)
        return True


class JsonFormatter(logging.Formatter):
    """Formata registros de log em JSON linha-a-linha com timestamp UTC ISO-8601."""

    def format(self, record: logging.LogRecord) -> str:
        payload: dict[str, Any] = {
            "timestamp_utc": datetime.fromtimestamp(record.created, tz=UTC).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "run_id": get_run_id(),
            "message": record.getMessage(),
        }
        if record.exc_info:
            payload["exception"] = self.formatException(record.exc_info)
        extra_context = getattr(record, "context", None)
        if isinstance(extra_context, dict):
            payload["context"] = extra_context
        return json.dumps(payload, ensure_ascii=False)


def configure_logging(config_path: Path | None = None, level: str = "INFO") -> None:
    """Inicializa logging a partir de config/logging.yaml ou fallback estruturado."""
    if config_path and config_path.exists():
        cfg = yaml.safe_load(config_path.read_text(encoding="utf-8"))
        logging.config.dictConfig(cfg)
        logging.getLogger().setLevel(level.upper())
        return

    handler = logging.StreamHandler()
    handler.setFormatter(JsonFormatter())
    handler.addFilter(SensitiveDataFilter())

    root_logger = logging.getLogger()
    root_logger.handlers.clear()
    root_logger.addHandler(handler)
    root_logger.setLevel(level.upper())


def get_logger(name: str) -> logging.Logger:
    """Retorna logger padronizado para o módulo especificado."""
    return logging.getLogger(name)
