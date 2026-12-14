"""Conectores de ingestão para fontes públicas do setor elétrico e meteorologia."""

from tupan.ingestion.aneel import ANEELSigaConnector
from tupan.ingestion.base import (
    BaseConnector,
    IngestionRequest,
    IngestionResult,
    SchemaValidationError,
)
from tupan.ingestion.inmet import INMETConnector
from tupan.ingestion.ons import ONSConnector

__all__ = [
    "ANEELSigaConnector",
    "BaseConnector",
    "INMETConnector",
    "IngestionRequest",
    "IngestionResult",
    "ONSConnector",
    "SchemaValidationError",
]
