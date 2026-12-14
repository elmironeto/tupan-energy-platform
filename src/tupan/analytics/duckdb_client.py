"""Cliente DuckDB embarcado para consultas analíticas sobre Parquet no MinIO/S3."""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any

import duckdb

from tupan.common.config import Settings


def _strip_scheme(endpoint_url: str) -> str:
    return endpoint_url.removeprefix("https://").removeprefix("http://").rstrip("/")


class DuckDBAnalyticsClient:
    """Gerencia conexões DuckDB embarcadas com limites conservadores de memória e CPU."""

    def __init__(
        self,
        settings: Settings,
        *,
        database_path: Path | None = None,
        enable_s3: bool = True,
    ) -> None:
        self._settings = settings
        self._database_path = database_path
        self._enable_s3 = enable_s3

    @contextmanager
    def connect(self, *, read_only: bool = False) -> Iterator[duckdb.DuckDBPyConnection]:
        """Abre conexão DuckDB em memória ou arquivo com spill-to-disk e suporte S3/MinIO."""
        db_target = str(self._database_path) if self._database_path else ":memory:"
        conn = duckdb.connect(db_target, read_only=read_only)
        try:
            duck_cfg = self._settings.load_app_yaml().duckdb
            temp_dir = Path(duck_cfg.temp_directory)
            temp_dir.mkdir(parents=True, exist_ok=True)
            conn.execute(f"SET memory_limit = '{duck_cfg.memory_limit}'")
            conn.execute(f"SET threads = {duck_cfg.threads}")
            conn.execute(f"SET temp_directory = '{temp_dir.as_posix()}'")
            conn.execute("SET TimeZone = 'UTC'")

            if self._enable_s3:
                try:
                    conn.execute("LOAD httpfs")
                except duckdb.Error:
                    conn.execute("INSTALL httpfs")
                    conn.execute("LOAD httpfs")

                endpoint = _strip_scheme(self._settings.MINIO_ENDPOINT_URL).replace("'", "''")
                access = self._settings.MINIO_APP_ACCESS_KEY.replace("'", "''")
                secret = self._settings.MINIO_APP_SECRET_KEY.replace("'", "''")
                region = self._settings.MINIO_REGION.replace("'", "''")
                use_ssl = "true" if self._settings.MINIO_USE_SSL else "false"

                conn.execute(f"SET s3_endpoint = '{endpoint}'")
                conn.execute(f"SET s3_access_key_id = '{access}'")
                conn.execute(f"SET s3_secret_access_key = '{secret}'")
                conn.execute(f"SET s3_region = '{region}'")
                conn.execute(f"SET s3_use_ssl = {use_ssl}")
                conn.execute("SET s3_url_style = 'path'")

            yield conn
        finally:
            conn.close()

    def query_records(
        self,
        sql: str,
        params: list[Any] | None = None,
    ) -> list[dict[str, Any]]:
        """Executa consulta analítica e retorna lista de dicionários serializáveis."""
        with self.connect() as conn:
            cursor = conn.execute(sql, params or [])
            if not cursor.description:
                return []
            columns = [str(col[0]) for col in cursor.description]
            rows = cursor.fetchall()
            return [dict(zip(columns, row, strict=True)) for row in rows]

    def summarize_gold_energy_by_source(
        self,
        *,
        data_mode: str = "real",
    ) -> list[dict[str, Any]]:
        """Consulta diretamente os Parquets Gold no MinIO agregando geração por fonte."""
        if data_mode not in {"real", "synthetic"}:
            raise ValueError(f"data_mode inválido: {data_mode}")

        bucket = self._settings.MINIO_BUCKET_GOLD
        ind_uri = f"s3://{bucket}/{data_mode}/model=fact_energy_indicators/data.parquet"
        src_uri = f"s3://{bucket}/{data_mode}/model=dim_energy_source/data.parquet"

        sql = f"""
            SELECT
                s.energy_source_code,
                s.energy_source_name,
                s.is_renewable,
                COUNT(*) AS indicator_days_rows,
                ROUND(COALESCE(SUM(i.total_generation_mwh), 0.0), 3) AS total_generation_mwh,
                ROUND(AVG(i.avg_capacity_factor), 4) AS mean_capacity_factor,
                MAX(i.active_plants_count) AS max_active_plants
            FROM read_parquet('{ind_uri}') AS i
            JOIN read_parquet('{src_uri}') AS s
              ON i.energy_source_sk = s.energy_source_sk
            GROUP BY 1, 2, 3
            ORDER BY total_generation_mwh DESC
        """  # noqa: S608
        return self.query_records(sql)
