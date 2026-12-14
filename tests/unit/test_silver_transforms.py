"""Testes unitários das transformações Bronze -> Silver (UTC, unidades e deduplicação)."""

from __future__ import annotations

import zipfile
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from tupan.common.config import Settings
from tupan.processing.silver import (
    parse_br_number,
    parse_inmet_utc_timestamp,
    parse_ons_brt_to_utc,
    transform_aneel_siga_file,
    transform_inmet_zip_file,
    transform_ons_generation_file,
)


@pytest.mark.unit
def test_brazilian_number_and_timestamp_parsers() -> None:
    assert parse_br_number("1.234,56") == 1234.56
    assert parse_br_number(",45") == 0.45
    assert parse_br_number("-,75") == -0.75
    assert parse_br_number("-9999") is None

    utc_dt, raw = parse_ons_brt_to_utc("2025-01-15 00:00:00")
    assert utc_dt is not None
    assert utc_dt.hour == 3
    assert raw == "2025-01-15 00:00:00"

    inmet_dt = parse_inmet_utc_timestamp("2024/01/15", "1200 UTC")
    assert inmet_dt is not None
    assert inmet_dt.hour == 12
    assert inmet_dt.year == 2024


@pytest.mark.unit
def test_transform_ons_generation_deduplicates_and_normalizes_utc(
    isolated_settings: Settings,
    tmp_path: Path,
) -> None:
    src = tmp_path / "ons_raw.parquet"
    dst = tmp_path / "ons_silver.parquet"
    table = pa.table(
        {
            "din_instante": ["2025-01-01 00:00:00", "2025-01-01 00:00:00"],
            "id_subsistema": ["se", "se"],
            "nom_subsistema": ["Sudeste", "Sudeste"],
            "id_estado": ["mg", "mg"],
            "nom_estado": ["Minas Gerais", "Minas Gerais"],
            "nom_tipousina": ["Hidroelétrica", "Hidroelétrica"],
            "nom_usina": ["USINA_TESTE", "USINA_TESTE"],
            "id_ons": ["ONS01", "ONS01"],
            "ceg": ["UHE.PH.MG.000001-0.01", "UHE.PH.MG.000001-0.01"],
            "val_geracao": [100.0, 120.5],
        }
    )
    pq.write_table(table, src)

    rows = transform_ons_generation_file(
        input_path=src,
        file_format="parquet",
        output_path=dst,
        is_synthetic=True,
        source_bronze_uri="s3://tupan-bronze/test.parquet",
        settings=isolated_settings,
    )
    assert rows == 1
    conn = duckdb.connect(":memory:")
    conn.execute("SET TimeZone = 'UTC'")
    conn.read_parquet(dst.as_posix()).create_view("ons_silver")
    rec = conn.execute(
        "SELECT EXTRACT(HOUR FROM event_ts_utc), generation_mw, is_synthetic FROM ons_silver"
    ).fetchone()
    conn.close()
    assert rec == (3, 120.5, True)


@pytest.mark.unit
def test_transform_aneel_converts_kw_to_mw_and_cleans_zero_coords(
    isolated_settings: Settings,
    tmp_path: Path,
) -> None:
    src = tmp_path / "siga.csv"
    dst = tmp_path / "aneel_silver.parquet"
    csv_body = "\n".join(
        [
            "DatGeracaoConjuntoDados;NomEmpreendimento;CodCEG;SigUFPrincipal;"
            "SigTipoGeracao;DscFaseUsina;DscOrigemCombustivel;DscFonteCombustivel;"
            "DatEntradaOperacao;MdaPotenciaOutorgadaKw;MdaPotenciaFiscalizadaKw;"
            "MdaGarantiaFisicaKw;NumCoordNEmpreendimento;NumCoordEEmpreendimento;"
            "DscSubBacia;DscMuninicpios",
            "2026-12-01;USINA_A;UHE.01;MG;UHE;Operação;Hídrica;Hidráulica;"
            "2015-01-01;250000,00;250000,00;100000,00;-19,74;-47,93;Rio Grande;Uberaba",
            "2026-12-01;USINA_ZERO;UFV.02;BA;UFV;Operação;Solar;Solar;"
            "2020-01-01;50000,00;50000,00;;0,00;0,00;São Francisco;Lapa",
        ]
    )
    src.write_bytes(csv_body.encode("latin-1"))

    rows = transform_aneel_siga_file(
        input_path=src,
        output_path=dst,
        is_synthetic=True,
        source_bronze_uri="s3://tupan-bronze/siga.csv",
        settings=isolated_settings,
    )
    assert rows == 2
    conn = duckdb.connect(":memory:")
    conn.read_parquet(dst.as_posix()).create_view("aneel_silver")
    out = conn.execute(
        "SELECT ceg_code, granted_capacity_mw, latitude FROM aneel_silver ORDER BY ceg_code"
    ).fetchall()
    conn.close()
    assert out == [("UFV.02", 50.0, None), ("UHE.01", 250.0, -19.74)]


@pytest.mark.unit
def test_transform_inmet_zip_streaming_handles_latin1_and_dedup(
    isolated_settings: Settings,
    tmp_path: Path,
) -> None:
    zip_path = tmp_path / "inmet_2026.zip"
    stn_out = tmp_path / "stations.parquet"
    obs_out = tmp_path / "obs.parquet"
    content = "\n".join(
        [
            "REGIAO:;SE",
            "UF:;MG",
            "ESTACAO:;UBERABA",
            "CODIGO (WMO):;A568",
            "LATITUDE:;-19,7100",
            "LONGITUDE:;-47,9619",
            "ALTITUDE:;778,0",
            "DATA DE FUNDACAO:;18/05/07",
            "Data;Hora UTC;PRECIPITAÇÃO TOTAL, HORÁRIO (mm);"
            "PRESSAO ATMOSFERICA AO NIVEL DA ESTACAO, HORARIA (mB);"
            "RADIACAO GLOBAL (Kj/m²);TEMPERATURA DO AR - BULBO SECO, HORARIA (°C);"
            "UMIDADE RELATIVA DO AR, HORARIA (%);VENTO, VELOCIDADE HORARIA (m/s);",
            "2026/01/01;1200 UTC;,4;925,0;1800,0;26,5;65;3,2;",
            "2026/01/01;1200 UTC;,4;925,0;1800,0;26,5;65;3,2;",
            "2026/01/01;1300 UTC;-9999;924,8;2100,0;28,1;58;4,0;",
        ]
    )
    with zipfile.ZipFile(zip_path, "w") as zf:
        zf.writestr("INMET_SE_MG_A568_2026.CSV", content.encode("latin-1"))

    stn_rows, obs_rows = transform_inmet_zip_file(
        input_path=zip_path,
        stations_output_path=stn_out,
        observations_output_path=obs_out,
        is_synthetic=True,
        source_bronze_uri="s3://tupan-bronze/inmet.zip",
        settings=isolated_settings,
    )
    assert stn_rows == 1
    assert obs_rows == 2