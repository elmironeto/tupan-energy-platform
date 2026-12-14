"""Testes de qualidade de dados (nulos, duplicidades, faixas, datas e coordenadas)."""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from tupan.quality.checks import QualityEvaluator


@pytest.mark.data_quality
def test_quality_evaluator_detects_nulls_duplicates_ranges_and_coords(tmp_path: Path) -> None:
    parquet_path = tmp_path / "dirty_weather.parquet"
    table = pa.table(
        {
            "wmo_code": ["A568", "A568", None],
            "observation_ts_utc": [
                datetime(2025, 1, 1, 12, 0, tzinfo=UTC),
                datetime(2025, 1, 1, 12, 0, tzinfo=UTC),
                datetime(1995, 1, 1, 12, 0, tzinfo=UTC),
            ],
            "latitude": [-19.71, -19.71, 45.0],
            "longitude": [-47.96, -47.96, 10.0],
            "temperature_c": [25.0, 25.0, 88.0],
        }
    )
    pq.write_table(table, parquet_path)

    evaluator = QualityEvaluator(Path("config/quality_rules.yaml"))
    results = evaluator.evaluate_parquet(
        parquet_path=parquet_path,
        dataset_name="inmet_observations",
        required_columns=["wmo_code", "observation_ts_utc"],
        unique_key_columns=["wmo_code", "observation_ts_utc"],
        timestamp_column="observation_ts_utc",
        lat_lon_columns=("latitude", "longitude"),
        range_checks={"temperature_c": (-15.0, 50.0)},
    )
    by_rule = {r.rule_name: r for r in results}

    assert by_rule["not_null_wmo_code"].passed is False
    assert by_rule["not_null_wmo_code"].failed_rows == 1
    assert by_rule["no_duplicate_natural_keys"].passed is False
    assert by_rule["valid_timestamp_bounds_observation_ts_utc"].passed is False
    assert by_rule["valid_brazil_coordinates"].passed is False
    assert by_rule["range_check_temperature_c"].passed is False
