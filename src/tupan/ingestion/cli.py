"""Interface CLI unificada para ingestão e backfill dos conectores da Fase 2."""

from __future__ import annotations

import argparse
import sys
from datetime import UTC, datetime

from tupan.common.config import get_settings
from tupan.common.db import DatabaseClient
from tupan.common.logging import configure_logging, get_logger
from tupan.common.storage import ObjectStorageClient
from tupan.ingestion.aneel import ANEELSigaConnector
from tupan.ingestion.base import BaseConnector, IngestionRequest
from tupan.ingestion.inmet import INMETConnector
from tupan.ingestion.ons import ONSConnector

logger = get_logger(__name__)


def expand_partition_range(start: str, end: str) -> list[str]:
    """Expande intervalo inclusivo de partições 'YYYY-MM' ou 'YYYY' para backfill."""
    if len(start) == 4 and len(end) == 4:
        start_y, end_y = int(start), int(end)
        if start_y > end_y:
            raise ValueError("backfill-start deve ser menor ou igual a backfill-end.")
        return [str(y) for y in range(start_y, end_y + 1)]

    if len(start) == 7 and len(end) == 7:
        sy, sm = map(int, start.split("-"))
        ey, em = map(int, end.split("-"))
        if (sy, sm) > (ey, em):
            raise ValueError("backfill-start deve ser menor ou igual a backfill-end.")
        partitions: list[str] = []
        y, m = sy, sm
        while (y, m) <= (ey, em):
            partitions.append(f"{y:04d}-{m:02d}")
            m += 1
            if m > 12:
                m = 1
                y += 1
        return partitions

    raise ValueError("Formato de backfill inválido. Use 'YYYY-MM' ou 'YYYY'.")


def build_connector(source: str, dataset: str | None) -> BaseConnector:
    """Instancia o conector correspondente com clientes compartilhados."""
    settings = get_settings()
    db = DatabaseClient(settings)
    storage = ObjectStorageClient(settings)

    if source == "ons":
        return ONSConnector(
            dataset=dataset or "geracao_usina",
            settings=settings,
            storage=storage,
            db=db,
        )
    if source == "aneel":
        return ANEELSigaConnector(settings=settings, storage=storage, db=db)
    if source == "inmet":
        return INMETConnector(settings=settings, storage=storage, db=db)

    raise ValueError(f"Fonte não suportada: {source}")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="tupan-ingest",
        description="TUPAN — Execução de conectores de ingestão Bronze (ONS, ANEEL, INMET).",
    )
    parser.add_argument("--source", required=True, choices=["ons", "aneel", "inmet"])
    parser.add_argument(
        "--dataset",
        default=None,
        help="Dataset ONS: 'geracao_usina' ou 'fator_capacidade'.",
    )
    parser.add_argument(
        "--partition",
        default=None,
        help="Partição única (ex.: 2026-11 ONS, 2024 INMET, 2026-12-01 ANEEL).",
    )
    parser.add_argument(
        "--backfill-start",
        default=None,
        help="Início do backfill (YYYY ou YYYY-MM).",
    )
    parser.add_argument(
        "--backfill-end",
        default=None,
        help="Fim do backfill (YYYY ou YYYY-MM).",
    )
    parser.add_argument(
        "--synthetic",
        action="store_true",
        help="Usa gerador sintético explícito isolado no prefixo synthetic/.",
    )
    parser.add_argument(
        "--force",
        action="store_true",
        help="Ignora checkpoints existentes e força reprocessamento/backfill.",
    )

    args = parser.parse_args(argv)
    settings = get_settings()
    configure_logging(
        settings.TUPAN_CONFIG_DIR / "logging.yaml",
        level=settings.TUPAN_LOG_LEVEL,
    )

    if args.backfill_start and args.backfill_end:
        partitions = expand_partition_range(args.backfill_start, args.backfill_end)
    elif args.partition:
        partitions = [args.partition]
    else:
        default_part = datetime.now(tz=UTC).strftime("%Y-%m-%d")
        partitions = [default_part]

    connector = build_connector(args.source, args.dataset)
    for part in partitions:
        result = connector.run(
            IngestionRequest(
                partition_key=part,
                force_reprocess=args.force,
                synthetic=args.synthetic,
            )
        )
        logger.info(
            "Resultado [%s/%s %s]: status=%s rows=%d synthetic=%s uri=%s",
            result.source_name,
            result.dataset_name,
            result.partition_key,
            result.status,
            result.row_count,
            result.is_synthetic,
            result.object_uri,
        )
    return 0


if __name__ == "__main__":
    sys.exit(main())
