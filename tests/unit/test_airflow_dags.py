"""Testes unitários de integridade estrutural das DAGs do Airflow (sem exigir airflow no host)."""

from __future__ import annotations

import ast
import sys
from pathlib import Path

import pytest

DAGS_DIR = Path("airflow/dags")


def _load_common_module() -> object:
    sys.path.insert(0, str(DAGS_DIR.resolve()))
    try:
        import tupan_common

        return tupan_common
    finally:
        sys.path.pop(0)


@pytest.mark.unit
def test_tupan_common_container_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("POSTGRES_HOST", raising=False)
    monkeypatch.delenv("MINIO_ENDPOINT_URL", raising=False)
    common = _load_common_module()
    env = common.build_container_env()  # type: ignore[attr-defined]
    assert env["POSTGRES_HOST"] == "postgres"
    assert env["MINIO_ENDPOINT_URL"] == "http://minio:9000"


@pytest.mark.unit
def test_airflow_dags_syntax_and_guardrails() -> None:
    dag_files = sorted(p for p in DAGS_DIR.glob("tupan_*.py") if p.name != "tupan_common.py")
    assert len(dag_files) >= 2

    discovered_dag_ids: set[str] = set()
    for dag_file in dag_files:
        source = dag_file.read_text(encoding="utf-8")
        tree = ast.parse(source, filename=str(dag_file))

        dag_calls = [
            node
            for node in ast.walk(tree)
            if isinstance(node, ast.Call)
            and isinstance(node.func, ast.Name)
            and node.func.id == "DAG"
        ]
        assert len(dag_calls) == 1, f"{dag_file} deve declarar exatamente uma DAG"

        kw_map = {kw.arg: kw.value for kw in dag_calls[0].keywords if kw.arg}
        assert "dag_id" in kw_map
        assert isinstance(kw_map["dag_id"], ast.Constant)
        dag_id = str(kw_map["dag_id"].value)
        assert dag_id not in discovered_dag_ids, f"dag_id duplicado: {dag_id}"
        discovered_dag_ids.add(dag_id)

        assert isinstance(kw_map.get("catchup"), ast.Constant)
        assert kw_map["catchup"].value is False, f"{dag_id} deve definir catchup=False"

        assert isinstance(kw_map.get("max_active_runs"), ast.Constant)
        assert kw_map["max_active_runs"].value == 1, f"{dag_id} deve definir max_active_runs=1"

    assert {"tupan_medallion_e2e", "tupan_databricks_sync"}.issubset(discovered_dag_ids)
