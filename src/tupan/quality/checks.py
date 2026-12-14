"""Avaliador vetorizado de regras de qualidade sobre Parquet via DuckDB."""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any
from uuid import UUID

import duckdb
import yaml

from tupan.common.db import DatabaseClient

_SAFE_IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def _validate_identifier(name: str) -> str:
    if not _SAFE_IDENTIFIER.match(name):
        raise ValueError(f"Identificador SQL inválido: {name!r}")
    return name


@dataclass(frozen=True)
class QualityCheckResult:
    """Resultado padronizado de uma regra de qualidade executada em Silver/Gold."""

    rule_name: str
    severity: str
    passed: bool
    failed_rows: int
    total_rows: int
    details: dict[str, Any] = field(default_factory=dict)


class QualityEvaluator:
    """Carrega config/quality_rules.yaml e audita datasets Parquet com DuckDB."""

    def __init__(self, rules_path: Path) -> None:
        raw: dict[str, Any] = {}
        if rules_path.exists():
            raw = yaml.safe_load(rules_path.read_text(encoding="utf-8")) or {}
        self._rules = raw

    def _run_count(self, conn: duckdb.DuckDBPyConnection, sql: str) -> int:
        row = conn.execute(sql).fetchone()
        return int(row[0]) if row else 0

    def evaluate_parquet(
        self,
        *,
        parquet_path: Path,
        dataset_name: str,
        required_columns: list[str],
        unique_key_columns: list[str],
        timestamp_column: str | None = None,
        lat_lon_columns: tuple[str, str] | None = None,
        range_checks: dict[str, tuple[float | None, float | None]] | None = None,
    ) -> list[QualityCheckResult]:
        """Executa bateria completa de checks sem carregar o Parquet na RAM Python."""
        results: list[QualityCheckResult] = []
        path_sql = parquet_path.as_posix().replace("'", "''")

        conn = duckdb.connect(":memory:")
        try:
            conn.execute("SET TimeZone = 'UTC'")
            view_sql = (
                f"CREATE VIEW target_ds AS SELECT * FROM read_parquet('{path_sql}')"  # noqa: S608
            )
            conn.execute(view_sql)
            total_rows = self._run_count(conn, "SELECT COUNT(*) FROM target_ds")
            results.append(
                QualityCheckResult(
                    rule_name="silver_non_empty",
                    severity="critical",
                    passed=total_rows > 0,
                    failed_rows=0 if total_rows > 0 else 1,
                    total_rows=total_rows,
                    details={"dataset": dataset_name, "total_rows": total_rows},
                )
            )

            # 1. Campos obrigatórios não nulos
            for raw_col in required_columns:
                col = _validate_identifier(raw_col)
                null_sql = f'SELECT COUNT(*) FROM target_ds WHERE "{col}" IS NULL'  # noqa: S608
                nulls = self._run_count(conn, null_sql)
                results.append(
                    QualityCheckResult(
                        rule_name=f"not_null_{col}",
                        severity="critical",
                        passed=nulls == 0,
                        failed_rows=nulls,
                        total_rows=total_rows,
                        details={"column": col},
                    )
                )

            # 2. Unicidade da chave natural pós-deduplicação
            if unique_key_columns:
                safe_keys = [_validate_identifier(c) for c in unique_key_columns]
                cols_expr = ", ".join(f'"{c}"' for c in safe_keys)
                dup_sql = f"""
                    SELECT COALESCE(SUM(cnt - 1), 0)
                    FROM (
                        SELECT COUNT(*) AS cnt
                        FROM target_ds
                        GROUP BY {cols_expr}
                        HAVING COUNT(*) > 1
                    )
                """  # noqa: S608
                dup_rows = self._run_count(conn, dup_sql)
                results.append(
                    QualityCheckResult(
                        rule_name="no_duplicate_natural_keys",
                        severity="critical",
                        passed=dup_rows == 0,
                        failed_rows=dup_rows,
                        total_rows=total_rows,
                        details={"key_columns": safe_keys},
                    )
                )

            # 3. Validade temporal (ano mínimo e proibição de datas futuras)
            if timestamp_column:
                ts_col = _validate_identifier(timestamp_column)
                t_rules = self._rules.get("temporal_rules", {})
                min_year = int(t_rules.get("min_valid_year", 2000))
                date_sql = f"""
                    SELECT COUNT(*) FROM target_ds
                    WHERE "{ts_col}" IS NOT NULL
                      AND (
                          EXTRACT(YEAR FROM "{ts_col}") < {min_year}
                          OR "{ts_col}" > (CURRENT_TIMESTAMP + INTERVAL '1 day')
                      )
                """  # noqa: S608
                invalid_dates = self._run_count(conn, date_sql)
                results.append(
                    QualityCheckResult(
                        rule_name=f"valid_timestamp_bounds_{ts_col}",
                        severity="error",
                        passed=invalid_dates == 0,
                        failed_rows=invalid_dates,
                        total_rows=total_rows,
                        details={"column": ts_col, "min_valid_year": min_year},
                    )
                )

            # 4. Coordenadas geográficas válidas no território brasileiro
            if lat_lon_columns:
                lat_col = _validate_identifier(lat_lon_columns[0])
                lon_col = _validate_identifier(lat_lon_columns[1])
                geo = self._rules.get("geographic_bounds_brazil", {})
                lat_min = float(geo.get("latitude_min", -34.0))
                lat_max = float(geo.get("latitude_max", 6.0))
                lon_min = float(geo.get("longitude_min", -74.5))
                lon_max = float(geo.get("longitude_max", -34.0))
                coord_sql = f"""
                    SELECT COUNT(*) FROM target_ds
                    WHERE ("{lat_col}" IS NOT NULL OR "{lon_col}" IS NOT NULL)
                      AND (
                          "{lat_col}" IS NULL OR "{lon_col}" IS NULL
                          OR "{lat_col}" < {lat_min} OR "{lat_col}" > {lat_max}
                          OR "{lon_col}" < {lon_min} OR "{lon_col}" > {lon_max}
                      )
                """  # noqa: S608
                bad_coords = self._run_count(conn, coord_sql)
                results.append(
                    QualityCheckResult(
                        rule_name="valid_brazil_coordinates",
                        severity="warning",
                        passed=bad_coords == 0,
                        failed_rows=bad_coords,
                        total_rows=total_rows,
                        details={
                            "lat_col": lat_col,
                            "lon_col": lon_col,
                            "bounds": [lat_min, lat_max, lon_min, lon_max],
                        },
                    )
                )

            # 5. Faixas numéricas permitidas
            for raw_col, (min_val, max_val) in (range_checks or {}).items():
                col = _validate_identifier(raw_col)
                predicates: list[str] = []
                if min_val is not None:
                    predicates.append(f'"{col}" < {float(min_val)}')
                if max_val is not None:
                    predicates.append(f'"{col}" > {float(max_val)}')
                if not predicates:
                    continue
                where_bad = " OR ".join(predicates)
                range_sql = f"""
                    SELECT COUNT(*) FROM target_ds
                    WHERE "{col}" IS NOT NULL AND ({where_bad})
                """  # noqa: S608
                out_of_range = self._run_count(conn, range_sql)
                results.append(
                    QualityCheckResult(
                        rule_name=f"range_check_{col}",
                        severity="warning",
                        passed=out_of_range == 0,
                        failed_rows=out_of_range,
                        total_rows=total_rows,
                        details={"column": col, "min": min_val, "max": max_val},
                    )
                )
        finally:
            conn.close()

        return results

    def persist_results(
        self,
        *,
        db: DatabaseClient,
        run_id: UUID,
        dataset_name: str,
        layer: str,
        results: list[QualityCheckResult],
    ) -> None:
        """Persiste todos os resultados na tabela quality.check_results."""
        for item in results:
            db.record_quality_check(
                run_id=run_id,
                dataset_name=dataset_name,
                layer=layer,
                rule_name=item.rule_name,
                severity=item.severity,
                passed=item.passed,
                failed_rows=item.failed_rows,
                total_rows=item.total_rows,
                details=item.details,
            )
