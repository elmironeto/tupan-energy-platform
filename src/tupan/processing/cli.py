"""CLI da Fase 3 para transformação Silver, exportação Gold, sync Databricks e DuckDB."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

from tupan.analytics.duckdb_client import DuckDBAnalyticsClient
from tupan.common.config import get_settings
from tupan.common.db import DatabaseClient
from tupan.common.logging import configure_logging, get_logger
from tupan.common.storage import ObjectStorageClient
from tupan.processing.databricks_sync import SILVER_DATASETS, sync_silver_to_databricks
from tupan.processing.gold_export import export_gold_marts_to_minio
from tupan.processing.silver import SilverTransformer

logger = get_logger(__name__)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="tupan-transform",
        description="TUPAN — Transformação Bronze->Silver, exportação Gold e sync Databricks.",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    p_silver = sub.add_parser("silver", help="Transforma artefatos Bronze em Silver Parquet.")
    p_silver.add_argument("--mode", choices=["real", "synthetic"], default="real")

    p_gold = sub.add_parser("gold-export", help="Exporta marts Gold do DuckDB para MinIO.")
    p_gold.add_argument("--mode", choices=["real", "synthetic"], default="real")
    p_gold.add_argument("--duckdb-path", default="data/tupan_analytics.duckdb")
    p_gold.add_argument("--schema", default="main_marts")

    p_query = sub.add_parser("query-summary", help="Consulta Gold Parquet via DuckDB embarcado.")
    p_query.add_argument("--mode", choices=["real", "synthetic"], default="real")

    p_dbx = sub.add_parser(
        "databricks-sync",
        help="Envia recorte Silver (MinIO) para Volume e tabelas Delta no Unity Catalog.",
    )
    p_dbx.add_argument("--mode", choices=["real", "synthetic"], default="real")
    p_dbx.add_argument(
        "--year-month",
        default=None,
        help="Recorte YYYY-MM para séries horárias ONS/INMET (ex.: 2024-01).",
    )
    p_dbx.add_argument(
        "--volume",
        default="staging_uploads",
        help="Nome do Volume Unity Catalog para staging (padrão: staging_uploads).",
    )
    p_dbx.add_argument(
        "--datasets",
        nargs="*",
        choices=list(SILVER_DATASETS),
        default=None,
        help="Subconjunto opcional de datasets Silver (padrão: todos os 5).",
    )
    p_dbx.add_argument(
        "--dry-run",
        action="store_true",
        help="Extrai recortes localmente e valida contagens sem enviar ao Databricks.",
    )

    args = parser.parse_args(argv)
    settings = get_settings()
    configure_logging(
        settings.TUPAN_CONFIG_DIR / "logging.yaml",
        level=settings.TUPAN_LOG_LEVEL,
    )

    db = DatabaseClient(settings)
    storage = ObjectStorageClient(settings)

    if args.command == "silver":
        transformer = SilverTransformer(settings=settings, storage=storage, db=db)
        results = transformer.run_all(is_synthetic=(args.mode == "synthetic"))
        for item in results:
            logger.info(
                "Silver [%s/%s]: rows=%d synthetic=%s uri=%s",
                item.silver_dataset,
                item.partition_key,
                item.row_count,
                item.is_synthetic,
                item.object_uri,
            )
        if not results:
            logger.warning("Nenhum artefato Bronze encontrado para mode=%s.", args.mode)
        return 0

    if args.command == "gold-export":
        _, exported = export_gold_marts_to_minio(
            settings=settings,
            storage=storage,
            db=db,
            duckdb_path=Path(args.duckdb_path),
            schema_name=args.schema,
            data_mode=args.mode,
        )
        for gold_item in exported:
            logger.info(
                "Gold [%s]: rows=%d synthetic=%s uri=%s",
                gold_item.model_name,
                gold_item.row_count,
                gold_item.is_synthetic,
                gold_item.object_uri,
            )
        return 0

    if args.command == "query-summary":
        analytics = DuckDBAnalyticsClient(settings)
        summary = analytics.summarize_gold_energy_by_source(data_mode=args.mode)
        print(json.dumps(summary, indent=2, ensure_ascii=False))
        return 0

    if args.command == "databricks-sync":
        _, synced = sync_silver_to_databricks(
            settings=settings,
            db=db,
            data_mode=args.mode,
            year_month=args.year_month,
            volume_name=args.volume,
            datasets=args.datasets,
            dry_run=args.dry_run,
        )
        for sync_item in synced:
            size_mb = sync_item.file_size_bytes / (1024 * 1024)
            logger.info(
                "DatabricksSync [%s -> %s]: rows=%d size=%.2fMB dry_run=%s",
                sync_item.dataset_name,
                sync_item.target_table,
                sync_item.row_count,
                size_mb,
                sync_item.dry_run,
            )
        return 0

    return 1


if __name__ == "__main__":
    sys.exit(main())
