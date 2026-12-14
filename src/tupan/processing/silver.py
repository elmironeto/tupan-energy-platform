"""Transformação Bronze -> Silver em Parquet com normalização UTC, dedup e qualidade.

Projetado para hardware restrito (16 GB RAM):
- Faz download por streaming do MinIO para diretório temporário efêmero.
- Processa ZIPs anuais do INMET estação por estação via pyarrow.ParquetWriter.
- Usa DuckDB embarcado com limite de memória (2 GB) e spill-to-disk para
  deduplicação determinística e exportação Snappy Parquet.
"""

from __future__ import annotations

import csv
import io
import re
import tempfile
import unicodedata
import zipfile
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from uuid import UUID
from zoneinfo import ZoneInfo

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

from tupan.common.config import Settings
from tupan.common.db import DatabaseClient
from tupan.common.logging import get_logger, set_run_id
from tupan.common.storage import ObjectStorageClient, compute_file_sha256
from tupan.quality.checks import QualityEvaluator

logger = get_logger(__name__)

_BRAZIL_TZ = ZoneInfo("America/Sao_Paulo")
_INMET_SENTINEL = -9999.0


@dataclass(frozen=True)
class BronzeArtifactRef:
    """Referência de artefato Bronze recuperada de metadata.data_lineage."""

    lineage_id: UUID
    run_id: UUID
    source_name: str
    dataset_name: str
    object_uri: str
    file_format: str
    is_synthetic: bool
    ingested_at: datetime


@dataclass(frozen=True)
class SilverTransformResult:
    """Resumo auditável de uma materialização Silver em Parquet."""

    run_id: UUID
    silver_dataset: str
    partition_key: str
    object_uri: str
    row_count: int
    file_size_bytes: int
    checksum_sha256: str
    is_synthetic: bool
    quality_passed_critical: bool


def normalize_ascii_upper(text: str) -> str:
    """Remove acentos e normaliza rótulos de cabeçalhos governamentais."""
    decomposed = unicodedata.normalize("NFKD", text)
    return decomposed.encode("ascii", "ignore").decode("ascii").strip().upper()


def parse_br_number(raw: str | None) -> float | None:
    """Converte strings numéricas brasileiras ('1.234,56', ',4', '-9999') para float."""
    if raw is None:
        return None
    cleaned = raw.strip()
    if not cleaned or cleaned in {"-", "NULL", "null", "NaN"}:
        return None
    if "," in cleaned and "." in cleaned:
        cleaned = cleaned.replace(".", "").replace(",", ".")
    elif "," in cleaned:
        if cleaned.startswith(","):
            cleaned = f"0{cleaned}"
        elif cleaned.startswith("-,"):
            cleaned = f"-0{cleaned[1:]}"
        cleaned = cleaned.replace(",", ".")
    try:
        val = float(cleaned)
    except ValueError:
        return None
    if val <= _INMET_SENTINEL:
        return None
    return val


def parse_inmet_utc_timestamp(date_str: str, time_str: str) -> datetime | None:
    """Converte Data ('YYYY/MM/DD' ou 'YYYY-MM-DD') + Hora UTC ('0000 UTC'/'00:00') para UTC."""
    d_clean = date_str.strip().replace("-", "/")
    t_clean = time_str.strip().upper().replace("UTC", "").replace(":", "").strip()
    if not d_clean or not t_clean:
        return None
    digits = re.sub(r"\D", "", t_clean)
    if len(digits) < 4:
        digits = digits.zfill(4)
    try:
        hour = int(digits[:2])
        minute = int(digits[2:4])
        base_date = datetime.strptime(d_clean, "%Y/%m/%d")
        return base_date.replace(hour=hour, minute=minute, tzinfo=UTC)
    except ValueError:
        return None


def parse_ons_brt_to_utc(raw_value: Any) -> tuple[datetime | None, str]:
    """Converte timestamp ONS (America/Sao_Paulo) para UTC preservando referência original."""
    if raw_value is None:
        return None, ""
    if isinstance(raw_value, datetime):
        raw_str = raw_value.isoformat()
        dt_local = raw_value.replace(tzinfo=_BRAZIL_TZ) if raw_value.tzinfo is None else raw_value
        return dt_local.astimezone(UTC), raw_str
    raw_str = str(raw_value).strip()
    if not raw_str:
        return None, ""
    for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%dT%H:%M:%S", "%Y-%m-%d %H:%M:%S.%f"):
        try:
            dt_local = datetime.strptime(raw_str, fmt).replace(tzinfo=_BRAZIL_TZ)
            return dt_local.astimezone(UTC), raw_str
        except ValueError:
            continue
    try:
        dt_parsed = datetime.fromisoformat(raw_str)
        if dt_parsed.tzinfo is None:
            dt_parsed = dt_parsed.replace(tzinfo=_BRAZIL_TZ)
        return dt_parsed.astimezone(UTC), raw_str
    except ValueError:
        return None, raw_str


def _extract_partition_from_uri(uri: str) -> str:
    match = re.search(r"partition=([^/]+)", uri)
    return match.group(1) if match else "latest"


def _parse_s3_uri(uri: str) -> tuple[str, str]:
    if not uri.startswith("s3://"):
        raise ValueError(f"URI S3 inválida: {uri}")
    body = uri.removeprefix("s3://")
    bucket, _, key = body.partition("/")
    if not bucket or not key:
        raise ValueError(f"URI S3 incompleta: {uri}")
    return bucket, key


def _configure_local_duckdb(conn: duckdb.DuckDBPyConnection, settings: Settings) -> None:
    cfg = settings.load_app_yaml().duckdb
    temp_dir = Path(cfg.temp_directory)
    temp_dir.mkdir(parents=True, exist_ok=True)
    conn.execute(f"SET memory_limit = '{cfg.memory_limit}'")
    conn.execute(f"SET threads = {cfg.threads}")
    conn.execute(f"SET temp_directory = '{temp_dir.as_posix()}'")
    conn.execute("SET TimeZone = 'UTC'")


def transform_ons_generation_file(
    *,
    input_path: Path,
    file_format: str,
    output_path: Path,
    is_synthetic: bool,
    source_bronze_uri: str,
    settings: Settings,
) -> int:
    """Normaliza ONS geracao_usina (Parquet/CSV) para Silver Parquet tipado em UTC."""
    src = input_path.as_posix().replace("'", "''")
    dst = output_path.as_posix().replace("'", "''")
    bronze_esc = source_bronze_uri.replace("'", "''")

    conn = duckdb.connect(":memory:")
    try:
        _configure_local_duckdb(conn, settings)
        if file_format == "parquet":
            read_sql = f"CREATE VIEW raw_ons AS SELECT * FROM read_parquet('{src}')"  # noqa: S608
        else:
            read_sql = (
                f"CREATE VIEW raw_ons AS SELECT * FROM read_csv('{src}', "  # noqa: S608
                "delim=';', header=true)"
            )
        conn.execute(read_sql)

        cols = {str(row[0]).lower() for row in conn.execute("DESCRIBE raw_ons").fetchall()}
        col_mod = "cod_modalidadeoperacao" if "cod_modalidadeoperacao" in cols else "NULL"
        col_comb = "nom_tipocombustivel" if "nom_tipocombustivel" in cols else "NULL"
        col_nom_est = "nom_estado" if "nom_estado" in cols else "id_estado"

        copy_sql = f"""
            COPY (
                WITH parsed AS (
                    SELECT
                        timezone('America/Sao_Paulo', TRY_CAST(din_instante AS TIMESTAMP))
                            AS event_ts_utc,
                        CAST(din_instante AS VARCHAR) AS source_timestamp_raw,
                        'America/Sao_Paulo' AS source_timezone,
                        UPPER(TRIM(CAST(id_subsistema AS VARCHAR))) AS subsystem_id,
                        TRIM(CAST(nom_subsistema AS VARCHAR)) AS subsystem_name,
                        UPPER(TRIM(CAST(id_estado AS VARCHAR))) AS state_uf,
                        TRIM(CAST({col_nom_est} AS VARCHAR)) AS state_name,
                        TRIM(CAST({col_mod} AS VARCHAR)) AS operation_modality,
                        UPPER(TRIM(CAST(nom_tipousina AS VARCHAR))) AS plant_type_raw,
                        TRIM(CAST({col_comb} AS VARCHAR)) AS fuel_type_raw,
                        TRIM(CAST(nom_usina AS VARCHAR)) AS plant_name,
                        NULLIF(TRIM(CAST(id_ons AS VARCHAR)), '') AS ons_plant_id,
                        NULLIF(NULLIF(UPPER(TRIM(CAST(ceg AS VARCHAR))), ''), '-') AS ceg_code,
                        TRY_CAST(REPLACE(CAST(val_geracao AS VARCHAR), ',', '.') AS DOUBLE)
                            AS generation_mw,
                        {str(is_synthetic).upper()} AS is_synthetic,
                        '{bronze_esc}' AS bronze_source_uri,
                        CURRENT_TIMESTAMP AS silver_processed_at_utc
                    FROM raw_ons
                ),
                dedup AS (
                    SELECT
                        *,
                        ROW_NUMBER() OVER (
                            PARTITION BY
                                event_ts_utc,
                                COALESCE(ons_plant_id, ''),
                                COALESCE(ceg_code, ''),
                                COALESCE(plant_name, '')
                            ORDER BY generation_mw DESC NULLS LAST
                        ) AS rn
                    FROM parsed
                    WHERE event_ts_utc IS NOT NULL
                )
                SELECT * EXCLUDE (rn)
                FROM dedup
                WHERE rn = 1
            ) TO '{dst}' (FORMAT PARQUET, COMPRESSION SNAPPY)
        """  # noqa: S608
        conn.execute(copy_sql)
        cnt_sql = f"SELECT COUNT(*) FROM read_parquet('{dst}')"  # noqa: S608
        row = conn.execute(cnt_sql).fetchone()
        return int(row[0]) if row else 0
    finally:
        conn.close()


def transform_ons_capacity_factor_file(
    *,
    input_path: Path,
    file_format: str,
    output_path: Path,
    is_synthetic: bool,
    source_bronze_uri: str,
    settings: Settings,
) -> int:
    """Normaliza ONS fator_capacidade (Parquet/CSV) tratando variações de colunas reais."""
    src = input_path.as_posix().replace("'", "''")
    dst = output_path.as_posix().replace("'", "''")
    bronze_esc = source_bronze_uri.replace("'", "''")

    conn = duckdb.connect(":memory:")
    try:
        _configure_local_duckdb(conn, settings)
        if file_format == "parquet":
            read_sql = f"CREATE VIEW raw_fc AS SELECT * FROM read_parquet('{src}')"  # noqa: S608
        else:
            read_sql = (
                f"CREATE VIEW raw_fc AS SELECT * FROM read_csv('{src}', "  # noqa: S608
                "delim=';', header=true)"
            )
        conn.execute(read_sql)

        cols = {str(row[0]).lower() for row in conn.execute("DESCRIBE raw_fc").fetchall()}
        plant_col = (
            "nom_usina_conjunto"
            if "nom_usina_conjunto" in cols
            else ("nom_usina" if "nom_usina" in cols else "'CONJUNTO_NA'")
        )
        type_col = "nom_tipousina" if "nom_tipousina" in cols else "'EOLICA_SOLAR'"
        sub_name_col = "nom_subsistema" if "nom_subsistema" in cols else "id_subsistema"
        est_name_col = "nom_estado" if "nom_estado" in cols else "id_estado"
        ons_id_col = "id_ons" if "id_ons" in cols else "NULL"
        ceg_col = "ceg" if "ceg" in cols else "NULL"

        copy_sql = f"""
            COPY (
                WITH parsed AS (
                    SELECT
                        timezone('America/Sao_Paulo', TRY_CAST(din_instante AS TIMESTAMP))
                            AS event_ts_utc,
                        CAST(din_instante AS VARCHAR) AS source_timestamp_raw,
                        'America/Sao_Paulo' AS source_timezone,
                        UPPER(TRIM(CAST(id_subsistema AS VARCHAR))) AS subsystem_id,
                        TRIM(CAST({sub_name_col} AS VARCHAR)) AS subsystem_name,
                        UPPER(TRIM(CAST(id_estado AS VARCHAR))) AS state_uf,
                        TRIM(CAST({est_name_col} AS VARCHAR)) AS state_name,
                        UPPER(TRIM(CAST({type_col} AS VARCHAR))) AS plant_type_raw,
                        TRIM(CAST({plant_col} AS VARCHAR)) AS plant_or_cluster_name,
                        NULLIF(TRIM(CAST({ons_id_col} AS VARCHAR)), '') AS ons_plant_id,
                        NULLIF(NULLIF(UPPER(TRIM(CAST({ceg_col} AS VARCHAR))), ''), '-')
                            AS ceg_code,
                        TRY_CAST(REPLACE(CAST(val_geracaoprogramada AS VARCHAR), ',', '.')
                            AS DOUBLE) AS programmed_generation_mw,
                        TRY_CAST(REPLACE(CAST(val_geracaoverificada AS VARCHAR), ',', '.')
                            AS DOUBLE) AS verified_generation_mw,
                        TRY_CAST(REPLACE(CAST(val_capacidadeinstalada AS VARCHAR), ',', '.')
                            AS DOUBLE) AS installed_capacity_mw,
                        TRY_CAST(REPLACE(CAST(val_fatorcapacidade AS VARCHAR), ',', '.')
                            AS DOUBLE) AS capacity_factor,
                        {str(is_synthetic).upper()} AS is_synthetic,
                        '{bronze_esc}' AS bronze_source_uri,
                        CURRENT_TIMESTAMP AS silver_processed_at_utc
                    FROM raw_fc
                ),
                dedup AS (
                    SELECT
                        *,
                        ROW_NUMBER() OVER (
                            PARTITION BY
                                event_ts_utc,
                                subsystem_id,
                                state_uf,
                                COALESCE(plant_or_cluster_name, ''),
                                COALESCE(plant_type_raw, '')
                            ORDER BY verified_generation_mw DESC NULLS LAST
                        ) AS rn
                    FROM parsed
                    WHERE event_ts_utc IS NOT NULL
                )
                SELECT * EXCLUDE (rn)
                FROM dedup
                WHERE rn = 1
            ) TO '{dst}' (FORMAT PARQUET, COMPRESSION SNAPPY)
        """  # noqa: S608
        conn.execute(copy_sql)
        cnt_sql = f"SELECT COUNT(*) FROM read_parquet('{dst}')"  # noqa: S608
        row = conn.execute(cnt_sql).fetchone()
        return int(row[0]) if row else 0
    finally:
        conn.close()


def transform_aneel_siga_file(
    *,
    input_path: Path,
    output_path: Path,
    is_synthetic: bool,
    source_bronze_uri: str,
    settings: Settings,
) -> int:
    """Transcodifica CSV ANEEL/SIGA para UTF-8 e converte kW->MW e coordenadas em Parquet."""
    raw_sample = input_path.read_bytes()[:16384]
    try:
        raw_sample.decode("utf-8-sig")
        src_encoding = "utf-8-sig"
    except UnicodeDecodeError:
        src_encoding = "latin-1"

    rows_buffer: dict[str, list[Any]] = {
        "snapshot_date": [],
        "plant_name": [],
        "ceg_code": [],
        "state_uf": [],
        "generation_type_code": [],
        "plant_phase": [],
        "fuel_origin": [],
        "fuel_source": [],
        "operation_start_date": [],
        "granted_capacity_mw": [],
        "inspected_capacity_mw": [],
        "physical_guarantee_mw": [],
        "latitude": [],
        "longitude": [],
        "sub_basin": [],
        "municipalities": [],
        "is_synthetic": [],
        "bronze_source_uri": [],
    }

    with input_path.open("r", encoding=src_encoding, errors="replace", newline="") as handle:
        reader = csv.DictReader(handle, delimiter=";")
        for row in reader:
            ceg = (row.get("CodCEG") or "").strip().upper()
            name = (row.get("NomEmpreendimento") or "").strip()
            uf = (row.get("SigUFPrincipal") or "").strip().upper()
            if not name and not ceg:
                continue

            lat = parse_br_number(row.get("NumCoordNEmpreendimento"))
            lon = parse_br_number(row.get("NumCoordEEmpreendimento"))
            if lat == 0.0 and lon == 0.0:
                lat, lon = None, None

            kw_out = parse_br_number(row.get("MdaPotenciaOutorgadaKw"))
            kw_fisc = parse_br_number(row.get("MdaPotenciaFiscalizadaKw"))
            kw_gf = parse_br_number(row.get("MdaGarantiaFisicaKw"))

            rows_buffer["snapshot_date"].append((row.get("DatGeracaoConjuntoDados") or "").strip())
            rows_buffer["plant_name"].append(name)
            rows_buffer["ceg_code"].append(ceg or None)
            rows_buffer["state_uf"].append(uf or None)
            rows_buffer["generation_type_code"].append(
                (row.get("SigTipoGeracao") or "").strip().upper() or None
            )
            rows_buffer["plant_phase"].append((row.get("DscFaseUsina") or "").strip() or None)
            rows_buffer["fuel_origin"].append(
                (row.get("DscOrigemCombustivel") or "").strip() or None
            )
            rows_buffer["fuel_source"].append(
                (row.get("DscFonteCombustivel") or "").strip() or None
            )
            rows_buffer["operation_start_date"].append(
                (row.get("DatEntradaOperacao") or "").strip() or None
            )
            rows_buffer["granted_capacity_mw"].append(
                round(kw_out / 1000.0, 6) if kw_out is not None else None
            )
            rows_buffer["inspected_capacity_mw"].append(
                round(kw_fisc / 1000.0, 6) if kw_fisc is not None else None
            )
            rows_buffer["physical_guarantee_mw"].append(
                round(kw_gf / 1000.0, 6) if kw_gf is not None else None
            )
            rows_buffer["latitude"].append(lat)
            rows_buffer["longitude"].append(lon)
            rows_buffer["sub_basin"].append((row.get("DscSubBacia") or "").strip() or None)
            rows_buffer["municipalities"].append(
                (row.get("DscMuninicpios") or row.get("DscMunicipios") or "").strip() or None
            )
            rows_buffer["is_synthetic"].append(is_synthetic)
            rows_buffer["bronze_source_uri"].append(source_bronze_uri)

    raw_parquet = output_path.parent / "_aneel_raw_stage.parquet"
    schema = pa.schema(
        [
            ("snapshot_date", pa.string()),
            ("plant_name", pa.string()),
            ("ceg_code", pa.string()),
            ("state_uf", pa.string()),
            ("generation_type_code", pa.string()),
            ("plant_phase", pa.string()),
            ("fuel_origin", pa.string()),
            ("fuel_source", pa.string()),
            ("operation_start_date", pa.string()),
            ("granted_capacity_mw", pa.float64()),
            ("inspected_capacity_mw", pa.float64()),
            ("physical_guarantee_mw", pa.float64()),
            ("latitude", pa.float64()),
            ("longitude", pa.float64()),
            ("sub_basin", pa.string()),
            ("municipalities", pa.string()),
            ("is_synthetic", pa.bool_()),
            ("bronze_source_uri", pa.string()),
        ]
    )
    pq.write_table(pa.Table.from_pydict(rows_buffer, schema=schema), raw_parquet)

    src = raw_parquet.as_posix().replace("'", "''")
    dst = output_path.as_posix().replace("'", "''")
    conn = duckdb.connect(":memory:")
    try:
        _configure_local_duckdb(conn, settings)
        copy_sql = f"""
            COPY (
                WITH dedup AS (
                    SELECT
                        *,
                        COALESCE(
                            ceg_code,
                            CONCAT('ANEEL:', UPPER(plant_name), ':', COALESCE(state_uf, 'NA'))
                        ) AS plant_natural_key,
                        CURRENT_TIMESTAMP AS silver_processed_at_utc,
                        ROW_NUMBER() OVER (
                            PARTITION BY COALESCE(
                                ceg_code,
                                CONCAT('ANEEL:', UPPER(plant_name), ':', COALESCE(state_uf, 'NA'))
                            )
                            ORDER BY inspected_capacity_mw DESC NULLS LAST,
                                     granted_capacity_mw DESC NULLS LAST
                        ) AS rn
                    FROM read_parquet('{src}')
                )
                SELECT * EXCLUDE (rn)
                FROM dedup
                WHERE rn = 1
            ) TO '{dst}' (FORMAT PARQUET, COMPRESSION SNAPPY)
        """  # noqa: S608
        conn.execute(copy_sql)
        cnt_sql = f"SELECT COUNT(*) FROM read_parquet('{dst}')"  # noqa: S608
        cnt_row = conn.execute(cnt_sql).fetchone()
        return int(cnt_row[0]) if cnt_row else 0
    finally:
        conn.close()
        if raw_parquet.exists():
            raw_parquet.unlink()


def _find_inmet_col_idx(headers: list[str], prefixes: tuple[str, ...]) -> int | None:
    for idx, col in enumerate(headers):
        if any(col.startswith(p) for p in prefixes):
            return idx
    return None


def _extract_br_col(row: list[str], idx: int | None) -> float | None:
    if idx is None or idx >= len(row):
        return None
    return parse_br_number(row[idx])


def transform_inmet_zip_file(
    *,
    input_path: Path,
    stations_output_path: Path,
    observations_output_path: Path,
    is_synthetic: bool,
    source_bronze_uri: str,
    settings: Settings,
) -> tuple[int, int]:
    """Processa ZIP anual do INMET em streaming por estação para Silver Parquet."""
    obs_schema = pa.schema(
        [
            ("wmo_code", pa.string()),
            ("state_uf", pa.string()),
            ("observation_ts_utc", pa.timestamp("us", tz="UTC")),
            ("source_timestamp_raw", pa.string()),
            ("source_timezone", pa.string()),
            ("precipitation_mm", pa.float64()),
            ("pressure_station_hpa", pa.float64()),
            ("solar_radiation_kj_m2", pa.float64()),
            ("temperature_c", pa.float64()),
            ("relative_humidity_pct", pa.float64()),
            ("wind_speed_ms", pa.float64()),
            ("is_synthetic", pa.bool_()),
            ("bronze_source_uri", pa.string()),
        ]
    )
    station_schema = pa.schema(
        [
            ("wmo_code", pa.string()),
            ("region_code", pa.string()),
            ("state_uf", pa.string()),
            ("station_name", pa.string()),
            ("latitude", pa.float64()),
            ("longitude", pa.float64()),
            ("altitude_m", pa.float64()),
            ("foundation_date_raw", pa.string()),
            ("is_synthetic", pa.bool_()),
            ("bronze_source_uri", pa.string()),
        ]
    )

    raw_obs_path = observations_output_path.parent / "_inmet_obs_raw.parquet"
    raw_stn_path = stations_output_path.parent / "_inmet_stn_raw.parquet"

    stations_rows: dict[str, list[Any]] = {name: [] for name in station_schema.names}
    writer = pq.ParquetWriter(raw_obs_path, obs_schema, compression="snappy")

    try:
        with zipfile.ZipFile(input_path, "r") as zf:
            csv_members = [m for m in zf.namelist() if m.upper().endswith(".CSV")]
            for member in csv_members:
                with zf.open(member, "r") as raw_stream:
                    text_stream = io.TextIOWrapper(
                        raw_stream, encoding="latin-1", errors="replace", newline=""
                    )
                    meta: dict[str, str] = {}
                    for _ in range(8):
                        line = text_stream.readline()
                        if not line:
                            break
                        parts = line.strip().split(";")
                        if len(parts) >= 2:
                            meta[normalize_ascii_upper(parts[0].rstrip(":"))] = parts[1].strip()

                    header_line = text_stream.readline()
                    if not header_line:
                        continue
                    headers = [normalize_ascii_upper(c) for c in header_line.split(";")]

                    wmo = meta.get("CODIGO (WMO)", "").strip().upper()
                    uf = meta.get("UF", "").strip().upper()
                    if not wmo:
                        continue

                    stations_rows["wmo_code"].append(wmo)
                    stations_rows["region_code"].append(meta.get("REGIAO", "").strip().upper())
                    stations_rows["state_uf"].append(uf)
                    stations_rows["station_name"].append(meta.get("ESTACAO", "").strip())
                    stations_rows["latitude"].append(parse_br_number(meta.get("LATITUDE")))
                    stations_rows["longitude"].append(parse_br_number(meta.get("LONGITUDE")))
                    stations_rows["altitude_m"].append(parse_br_number(meta.get("ALTITUDE")))
                    stations_rows["foundation_date_raw"].append(
                        meta.get("DATA DE FUNDACAO", "").strip()
                    )
                    stations_rows["is_synthetic"].append(is_synthetic)
                    stations_rows["bronze_source_uri"].append(source_bronze_uri)

                    idx_date = _find_inmet_col_idx(headers, ("DATA",))
                    idx_hour = _find_inmet_col_idx(headers, ("HORA",))
                    idx_prec = _find_inmet_col_idx(headers, ("PRECIPIT",))
                    idx_pres = _find_inmet_col_idx(
                        headers, ("PRESSAO ATMOSFERICA AO NIVEL",)
                    )
                    idx_rad = _find_inmet_col_idx(headers, ("RADIACAO GLOBAL",))
                    idx_temp = _find_inmet_col_idx(
                        headers, ("TEMPERATURA DO AR - BULBO SECO",)
                    )
                    idx_hum = _find_inmet_col_idx(
                        headers, ("UMIDADE RELATIVA DO AR, HORARIA",)
                    )
                    idx_wind = _find_inmet_col_idx(headers, ("VENTO, VELOCIDADE",))

                    if idx_date is None or idx_hour is None:
                        continue

                    batch: dict[str, list[Any]] = {name: [] for name in obs_schema.names}
                    reader = csv.reader(text_stream, delimiter=";")
                    for row in reader:
                        if len(row) <= max(idx_date, idx_hour):
                            continue
                        ts_utc = parse_inmet_utc_timestamp(row[idx_date], row[idx_hour])
                        if ts_utc is None:
                            continue

                        batch["wmo_code"].append(wmo)
                        batch["state_uf"].append(uf)
                        batch["observation_ts_utc"].append(ts_utc)
                        batch["source_timestamp_raw"].append(
                            f"{row[idx_date].strip()} {row[idx_hour].strip()}"
                        )
                        batch["source_timezone"].append("UTC")
                        batch["precipitation_mm"].append(_extract_br_col(row, idx_prec))
                        batch["pressure_station_hpa"].append(_extract_br_col(row, idx_pres))
                        batch["solar_radiation_kj_m2"].append(_extract_br_col(row, idx_rad))
                        batch["temperature_c"].append(_extract_br_col(row, idx_temp))
                        batch["relative_humidity_pct"].append(_extract_br_col(row, idx_hum))
                        batch["wind_speed_ms"].append(_extract_br_col(row, idx_wind))
                        batch["is_synthetic"].append(is_synthetic)
                        batch["bronze_source_uri"].append(source_bronze_uri)

                    if batch["wmo_code"]:
                        writer.write_table(pa.Table.from_pydict(batch, schema=obs_schema))
    finally:
        writer.close()

    pq.write_table(pa.Table.from_pydict(stations_rows, schema=station_schema), raw_stn_path)

    conn = duckdb.connect(":memory:")
    try:
        _configure_local_duckdb(conn, settings)
        stn_src = raw_stn_path.as_posix().replace("'", "''")
        stn_dst = stations_output_path.as_posix().replace("'", "''")
        stn_copy_sql = f"""
            COPY (
                WITH dedup AS (
                    SELECT
                        *,
                        CURRENT_TIMESTAMP AS silver_processed_at_utc,
                        ROW_NUMBER() OVER (
                            PARTITION BY wmo_code
                            ORDER BY latitude DESC NULLS LAST
                        ) AS rn
                    FROM read_parquet('{stn_src}')
                )
                SELECT * EXCLUDE (rn) FROM dedup WHERE rn = 1
            ) TO '{stn_dst}' (FORMAT PARQUET, COMPRESSION SNAPPY)
        """  # noqa: S608
        conn.execute(stn_copy_sql)

        obs_src = raw_obs_path.as_posix().replace("'", "''")
        obs_dst = observations_output_path.as_posix().replace("'", "''")
        obs_copy_sql = f"""
            COPY (
                WITH dedup AS (
                    SELECT
                        *,
                        CURRENT_TIMESTAMP AS silver_processed_at_utc,
                        ROW_NUMBER() OVER (
                            PARTITION BY wmo_code, observation_ts_utc
                            ORDER BY temperature_c DESC NULLS LAST
                        ) AS rn
                    FROM read_parquet('{obs_src}')
                )
                SELECT * EXCLUDE (rn) FROM dedup WHERE rn = 1
            ) TO '{obs_dst}' (FORMAT PARQUET, COMPRESSION SNAPPY)
        """  # noqa: S608
        conn.execute(obs_copy_sql)

        stn_cnt_sql = f"SELECT COUNT(*) FROM read_parquet('{stn_dst}')"  # noqa: S608
        obs_cnt_sql = f"SELECT COUNT(*) FROM read_parquet('{obs_dst}')"  # noqa: S608
        stn_cnt_row = conn.execute(stn_cnt_sql).fetchone()
        obs_cnt_row = conn.execute(obs_cnt_sql).fetchone()
        return (
            int(stn_cnt_row[0]) if stn_cnt_row else 0,
            int(obs_cnt_row[0]) if obs_cnt_row else 0,
        )
    finally:
        conn.close()
        for tmp_file in (raw_obs_path, raw_stn_path):
            if tmp_file.exists():
                tmp_file.unlink()


class SilverTransformer:
    """Orquestra Bronze -> Silver para todas as fontes ingeridas em metadata.data_lineage."""

    def __init__(
        self,
        *,
        settings: Settings,
        storage: ObjectStorageClient,
        db: DatabaseClient,
    ) -> None:
        self._settings = settings
        self._storage = storage
        self._db = db
        self._quality = QualityEvaluator(settings.TUPAN_CONFIG_DIR / "quality_rules.yaml")

    def list_latest_bronze_artifacts(
        self,
        *,
        source_name: str,
        dataset_name: str,
        is_synthetic: bool,
    ) -> list[BronzeArtifactRef]:
        """Retorna o artefato Bronze mais recente por partição sem misturar real/sintético."""
        with self._db.connection() as conn, conn.cursor() as cur:
            cur.execute(
                """
                SELECT lineage_id, run_id, source_name, dataset_name,
                       object_uri, file_format, is_synthetic, ingested_at
                FROM metadata.data_lineage
                WHERE layer = 'bronze'
                  AND source_name = %s
                  AND dataset_name = %s
                  AND is_synthetic = %s
                ORDER BY ingested_at DESC
                """,
                (source_name, dataset_name, is_synthetic),
            )
            rows = cur.fetchall()

        seen_partitions: set[str] = set()
        selected: list[BronzeArtifactRef] = []
        for r in rows:
            part = _extract_partition_from_uri(str(r["object_uri"]))
            if part in seen_partitions:
                continue
            seen_partitions.add(part)
            selected.append(
                BronzeArtifactRef(
                    lineage_id=r["lineage_id"],
                    run_id=r["run_id"],
                    source_name=str(r["source_name"]),
                    dataset_name=str(r["dataset_name"]),
                    object_uri=str(r["object_uri"]),
                    file_format=str(r["file_format"]),
                    is_synthetic=bool(r["is_synthetic"]),
                    ingested_at=r["ingested_at"],
                )
            )
        return selected

    def _publish_silver_parquet(
        self,
        *,
        run_id: UUID,
        source_name: str,
        silver_dataset: str,
        partition_key: str,
        parquet_path: Path,
        row_count: int,
        schema_version: str,
        is_synthetic: bool,
        required_columns: list[str],
        unique_key_columns: list[str],
        timestamp_column: str | None = None,
        lat_lon_columns: tuple[str, str] | None = None,
        range_checks: dict[str, tuple[float | None, float | None]] | None = None,
    ) -> SilverTransformResult:
        checks = self._quality.evaluate_parquet(
            parquet_path=parquet_path,
            dataset_name=silver_dataset,
            required_columns=required_columns,
            unique_key_columns=unique_key_columns,
            timestamp_column=timestamp_column,
            lat_lon_columns=lat_lon_columns,
            range_checks=range_checks,
        )
        self._quality.persist_results(
            db=self._db,
            run_id=run_id,
            dataset_name=silver_dataset,
            layer="silver",
            results=checks,
        )
        critical_ok = all(
            c.passed for c in checks if c.severity in {"critical", "error"}
        )
        if not critical_ok:
            failed = [c.rule_name for c in checks if not c.passed]
            raise RuntimeError(
                f"Qualidade Silver bloqueou publicação de {silver_dataset}: {failed}"
            )

        mode = "synthetic" if is_synthetic else "real"
        silver_key = f"{mode}/dataset={silver_dataset}/partition={partition_key}/data.parquet"
        checksum = compute_file_sha256(parquet_path)
        stored = self._storage.put_file(
            bucket=self._settings.MINIO_BUCKET_SILVER,
            key=silver_key,
            file_path=parquet_path,
            content_type="application/octet-stream",
            checksum_sha256=checksum,
            metadata={
                "source": source_name,
                "dataset": silver_dataset,
                "partition": partition_key,
                "schema-version": schema_version,
                "is-synthetic": str(is_synthetic).lower(),
            },
        )
        self._db.record_data_lineage(
            run_id=run_id,
            source_name=source_name,
            dataset_name=silver_dataset,
            layer="silver",
            object_uri=stored.uri,
            file_format="parquet",
            schema_version=schema_version,
            row_count=row_count,
            file_size_bytes=stored.size_bytes,
            checksum_sha256=stored.checksum_sha256,
            is_synthetic=is_synthetic,
        )
        return SilverTransformResult(
            run_id=run_id,
            silver_dataset=silver_dataset,
            partition_key=partition_key,
            object_uri=stored.uri,
            row_count=row_count,
            file_size_bytes=stored.size_bytes,
            checksum_sha256=stored.checksum_sha256,
            is_synthetic=is_synthetic,
            quality_passed_critical=critical_ok,
        )

    def run_all(self, *, is_synthetic: bool = False) -> list[SilverTransformResult]:
        """Transforma todos os datasets Bronze disponíveis (ONS, ANEEL, INMET) para Silver."""
        targets = [
            ("ons", "geracao_usina"),
            ("ons", "fator_capacidade"),
            ("aneel_siga", "siga_empreendimentos"),
            ("inmet", "dados_historicos_estacoes"),
        ]
        results: list[SilverTransformResult] = []
        for source_name, dataset_name in targets:
            artifacts = self.list_latest_bronze_artifacts(
                source_name=source_name,
                dataset_name=dataset_name,
                is_synthetic=is_synthetic,
            )
            for art in artifacts:
                results.extend(self.transform_artifact(art))
        return results

    def transform_artifact(self, artifact: BronzeArtifactRef) -> list[SilverTransformResult]:
        """Executa transformação Bronze -> Silver para um artefato específico."""
        partition_key = _extract_partition_from_uri(artifact.object_uri)
        run_id = self._db.start_pipeline_run(
            pipeline_name=f"silver_{artifact.source_name}_{artifact.dataset_name}",
            stage="silver",
            source_name=artifact.source_name,
            dataset_name=artifact.dataset_name,
            parameters={
                "bronze_uri": artifact.object_uri,
                "partition_key": partition_key,
                "is_synthetic": artifact.is_synthetic,
            },
        )
        set_run_id(str(run_id))

        try:
            with tempfile.TemporaryDirectory(prefix="tupan_silver_") as tmp_dir:
                work = Path(tmp_dir)
                bucket, key = _parse_s3_uri(artifact.object_uri)
                local_in = work / Path(key).name
                self._storage.download_file(bucket=bucket, key=key, dest_path=local_in)

                produced: list[SilverTransformResult] = []
                if artifact.source_name == "ons" and artifact.dataset_name == "geracao_usina":
                    out = work / "ons_geracao_usina.parquet"
                    rows = transform_ons_generation_file(
                        input_path=local_in,
                        file_format=artifact.file_format,
                        output_path=out,
                        is_synthetic=artifact.is_synthetic,
                        source_bronze_uri=artifact.object_uri,
                        settings=self._settings,
                    )
                    produced.append(
                        self._publish_silver_parquet(
                            run_id=run_id,
                            source_name="ons",
                            silver_dataset="ons_geracao_usina",
                            partition_key=partition_key,
                            parquet_path=out,
                            row_count=rows,
                            schema_version="silver_ons_generation_v1",
                            is_synthetic=artifact.is_synthetic,
                            required_columns=["event_ts_utc", "subsystem_id", "plant_name"],
                            unique_key_columns=[],
                            timestamp_column="event_ts_utc",
                            range_checks={"generation_mw": (0.0, None)},
                        )
                    )
                elif (
                    artifact.source_name == "ons"
                    and artifact.dataset_name == "fator_capacidade"
                ):
                    out = work / "ons_fator_capacidade.parquet"
                    rows = transform_ons_capacity_factor_file(
                        input_path=local_in,
                        file_format=artifact.file_format,
                        output_path=out,
                        is_synthetic=artifact.is_synthetic,
                        source_bronze_uri=artifact.object_uri,
                        settings=self._settings,
                    )
                    produced.append(
                        self._publish_silver_parquet(
                            run_id=run_id,
                            source_name="ons",
                            silver_dataset="ons_fator_capacidade",
                            partition_key=partition_key,
                            parquet_path=out,
                            row_count=rows,
                            schema_version="silver_ons_capacity_factor_v1",
                            is_synthetic=artifact.is_synthetic,
                            required_columns=["event_ts_utc", "subsystem_id", "state_uf"],
                            unique_key_columns=[],
                            timestamp_column="event_ts_utc",
                            range_checks={"capacity_factor": (0.0, 1.05)},
                        )
                    )
                elif artifact.source_name == "aneel_siga":
                    out = work / "aneel_siga.parquet"
                    rows = transform_aneel_siga_file(
                        input_path=local_in,
                        output_path=out,
                        is_synthetic=artifact.is_synthetic,
                        source_bronze_uri=artifact.object_uri,
                        settings=self._settings,
                    )
                    produced.append(
                        self._publish_silver_parquet(
                            run_id=run_id,
                            source_name="aneel_siga",
                            silver_dataset="aneel_siga",
                            partition_key=partition_key,
                            parquet_path=out,
                            row_count=rows,
                            schema_version="silver_aneel_siga_v1",
                            is_synthetic=artifact.is_synthetic,
                            required_columns=["plant_natural_key", "plant_name"],
                            unique_key_columns=["plant_natural_key"],
                            lat_lon_columns=("latitude", "longitude"),
                            range_checks={"granted_capacity_mw": (0.0, None)},
                        )
                    )
                elif artifact.source_name == "inmet":
                    stn_out = work / "inmet_stations.parquet"
                    obs_out = work / "inmet_observations.parquet"
                    stn_rows, obs_rows = transform_inmet_zip_file(
                        input_path=local_in,
                        stations_output_path=stn_out,
                        observations_output_path=obs_out,
                        is_synthetic=artifact.is_synthetic,
                        source_bronze_uri=artifact.object_uri,
                        settings=self._settings,
                    )
                    produced.append(
                        self._publish_silver_parquet(
                            run_id=run_id,
                            source_name="inmet",
                            silver_dataset="inmet_stations",
                            partition_key=partition_key,
                            parquet_path=stn_out,
                            row_count=stn_rows,
                            schema_version="silver_inmet_stations_v1",
                            is_synthetic=artifact.is_synthetic,
                            required_columns=["wmo_code", "state_uf"],
                            unique_key_columns=["wmo_code"],
                            lat_lon_columns=("latitude", "longitude"),
                        )
                    )
                    produced.append(
                        self._publish_silver_parquet(
                            run_id=run_id,
                            source_name="inmet",
                            silver_dataset="inmet_observations",
                            partition_key=partition_key,
                            parquet_path=obs_out,
                            row_count=obs_rows,
                            schema_version="silver_inmet_observations_v1",
                            is_synthetic=artifact.is_synthetic,
                            required_columns=["wmo_code", "observation_ts_utc"],
                            unique_key_columns=["wmo_code", "observation_ts_utc"],
                            timestamp_column="observation_ts_utc",
                            range_checks={
                                "temperature_c": (-15.0, 50.0),
                                "relative_humidity_pct": (0.0, 100.0),
                                "wind_speed_ms": (0.0, 75.0),
                                "precipitation_mm": (0.0, None),
                            },
                        )
                    )

                total_written = sum(item.row_count for item in produced)
                self._db.finish_pipeline_run(
                    run_id=run_id,
                    status="succeeded",
                    records_read=total_written,
                    records_written=total_written,
                )
                return produced
        except Exception as exc:
            self._db.finish_pipeline_run(
                run_id=run_id,
                status="failed",
                error_message=str(exc),
            )
            raise
