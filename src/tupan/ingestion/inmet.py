"""Conector INMET — Dados Históricos de Estações Automáticas (BDMEP).

Baixa arquivos anuais ZIP (https://portal.inmet.gov.br/uploads/dadoshistoricos/{year}.zip),
inspeciona por streaming o cabeçalho de 8 linhas de metadados de cada estação e as
colunas meteorológicas em ISO-8859-1 sem descompressão destrutiva.
"""

from __future__ import annotations

import csv
import io
import re
import unicodedata
import zipfile
from dataclasses import dataclass
from pathlib import Path

from tupan.common.config import Settings
from tupan.common.db import DatabaseClient
from tupan.common.storage import ObjectStorageClient, compute_file_sha256
from tupan.ingestion.base import BaseConnector, ExtractedArtifact, IngestionRequest, SchemaCheck
from tupan.ingestion.http_client import ResilientHttpClient

_YEAR_PATTERN = re.compile(r"^\d{4}$")
_REQUIRED_META_KEYS = frozenset({"UF", "ESTACAO", "CODIGO (WMO)", "LATITUDE", "LONGITUDE"})
_REQUIRED_HEADER_PREFIXES = ("DATA", "HORA", "PRECIPIT", "TEMPERATURA", "VENTO")


@dataclass(frozen=True)
class INMETStationSummary:
    """Metadados extraídos das 8 linhas iniciais de um CSV de estação INMET."""

    member_name: str
    uf: str
    station_name: str
    wmo_code: str
    latitude: float | None
    longitude: float | None
    row_count: int


def _normalize_ascii_upper(text: str) -> str:
    decomposed = unicodedata.normalize("NFKD", text)
    ascii_only = decomposed.encode("ascii", "ignore").decode("ascii")
    return ascii_only.strip().upper()


def _parse_br_float(raw: str) -> float | None:
    cleaned = raw.strip().replace(",", ".")
    if not cleaned:
        return None
    try:
        return float(cleaned)
    except ValueError:
        return None


def parse_inmet_csv_stream(raw_bytes: bytes, member_name: str) -> tuple[INMETStationSummary, bool]:
    """Lê metadados das 8 linhas iniciais e valida cabeçalho de uma estação INMET."""
    text_stream = io.TextIOWrapper(io.BytesIO(raw_bytes), encoding="latin-1", newline="")
    meta: dict[str, str] = {}
    for _ in range(8):
        line = text_stream.readline()
        if not line:
            break
        parts = line.strip().split(";")
        if len(parts) >= 2:
            key = _normalize_ascii_upper(parts[0].rstrip(":"))
            meta[key] = parts[1].strip()

    header_line = text_stream.readline()
    normalized_headers = [_normalize_ascii_upper(col) for col in header_line.split(";")]
    header_valid = all(
        any(col.startswith(prefix) for col in normalized_headers)
        for prefix in _REQUIRED_HEADER_PREFIXES
    ) and _REQUIRED_META_KEYS.issubset(meta.keys())

    reader = csv.reader(text_stream, delimiter=";")
    row_count = sum(1 for row in reader if row and row[0].strip())

    summary = INMETStationSummary(
        member_name=member_name,
        uf=meta.get("UF", ""),
        station_name=meta.get("ESTACAO", ""),
        wmo_code=meta.get("CODIGO (WMO)", ""),
        latitude=_parse_br_float(meta.get("LATITUDE", "")),
        longitude=_parse_br_float(meta.get("LONGITUDE", "")),
        row_count=row_count,
    )
    return summary, header_valid


class INMETConnector(BaseConnector):
    """Adaptador independente para arquivos anuais históricos do INMET."""

    source_name = "inmet"
    dataset_name = "dados_historicos_estacoes"
    schema_version = "inmet_bdmep_zip_v1"
    zip_url_template = "https://portal.inmet.gov.br/uploads/dadoshistoricos/{year}.zip"

    def __init__(
        self,
        *,
        settings: Settings,
        storage: ObjectStorageClient,
        db: DatabaseClient,
        http_client: ResilientHttpClient | None = None,
    ) -> None:
        super().__init__(settings=settings, storage=storage, db=db)
        self._http = http_client

    def _validate_year(self, partition_key: str) -> str:
        if not _YEAR_PATTERN.match(partition_key):
            raise ValueError(
                f"Partição INMET inválida: '{partition_key}'. Informe um ano 'YYYY' (ex.: 2024)."
            )
        return partition_key

    def _generate_synthetic_zip(self, year: str, work_dir: Path) -> ExtractedArtifact:
        """Gera arquivo ZIP sintético fiel ao formato real de estações INMET (latin-1)."""
        filename = f"SYNTHETIC_INMET_{year}.zip"
        dest = work_dir / filename

        station_mg = "\n".join(
            [
                "REGIAO:;SE",
                "UF:;MG",
                "ESTACAO:;UBERABA_SINTETICA",
                "CODIGO (WMO):;A568",
                "LATITUDE:;-19,71000000",
                "LONGITUDE:;-47,96194444",
                "ALTITUDE:;778,00",
                "DATA DE FUNDACAO:;18/05/07",
                (
                    "Data;Hora UTC;PRECIPITAÇÃO TOTAL, HORÁRIO (mm);"
                    "PRESSAO ATMOSFERICA AO NIVEL DA ESTACAO, HORARIA (mB);"
                    "RADIACAO GLOBAL (Kj/m²);"
                    "TEMPERATURA DO AR - BULBO SECO, HORARIA (°C);"
                    "UMIDADE RELATIVA DO AR, HORARIA (%);"
                    "VENTO, VELOCIDADE HORARIA (m/s);"
                ),
                f"{year}/01/01;0000 UTC;0,0;924,5;;22,4;74;2,1;",
                f"{year}/01/01;1200 UTC;1,4;926,1;1850,0;27,8;61;3,4;",
            ]
        )
        station_ba = "\n".join(
            [
                "REGIAO:;NE",
                "UF:;BA",
                "ESTACAO:;BOM_JESUS_DA_LAPA_SINTETICA",
                "CODIGO (WMO):;A418",
                "LATITUDE:;-13,25400000",
                "LONGITUDE:;-43,41690000",
                "ALTITUDE:;440,00",
                "DATA DE FUNDACAO:;22/09/06",
                (
                    "Data;Hora UTC;PRECIPITAÇÃO TOTAL, HORÁRIO (mm);"
                    "PRESSAO ATMOSFERICA AO NIVEL DA ESTACAO, HORARIA (mB);"
                    "RADIACAO GLOBAL (Kj/m²);"
                    "TEMPERATURA DO AR - BULBO SECO, HORARIA (°C);"
                    "UMIDADE RELATIVA DO AR, HORARIA (%);"
                    "VENTO, VELOCIDADE HORARIA (m/s);"
                ),
                f"{year}/01/01;1200 UTC;0,0;961,2;2640,5;33,1;42;5,2;",
            ]
        )

        with zipfile.ZipFile(dest, "w", compression=zipfile.ZIP_DEFLATED) as zf:
            zf.writestr(
                f"INMET_SE_MG_A568_UBERABA_SINTETICA_01-01-{year}_A_31-12-{year}.CSV",
                station_mg.encode("latin-1"),
            )
            zf.writestr(
                f"INMET_NE_BA_A418_BOM_JESUS_SINTETICA_01-01-{year}_A_31-12-{year}.CSV",
                station_ba.encode("latin-1"),
            )

        return ExtractedArtifact(
            local_path=dest,
            filename=filename,
            file_format="zip",
            content_type="application/zip",
            origin_url=f"synthetic://inmet/dadoshistoricos/{year}.zip",
            row_count=3,
            is_synthetic=True,
            checksum_sha256=compute_file_sha256(dest),
        )

    def extract(self, request: IngestionRequest, work_dir: Path) -> ExtractedArtifact:
        year = self._validate_year(request.partition_key)
        if request.synthetic:
            return self._generate_synthetic_zip(year, work_dir)

        url = self.zip_url_template.format(year=year)
        filename = f"INMET_{year}.zip"
        dest = work_dir / filename

        own_client = self._http is None
        client = self._http or ResilientHttpClient(timeout_seconds=90.0, max_retries=4)
        try:
            downloaded = client.download_to_file(url, dest)
        finally:
            if own_client:
                client.close()

        max_sample = int(request.extra_params.get("validation_sample_stations", 15))
        total_rows = 0
        with zipfile.ZipFile(dest, "r") as zf:
            csv_members = [m for m in zf.namelist() if m.upper().endswith(".CSV")]
            for member in csv_members[:max_sample]:
                summary, _ = parse_inmet_csv_stream(zf.read(member), member)
                total_rows += summary.row_count

        return ExtractedArtifact(
            local_path=dest,
            filename=filename,
            file_format="zip",
            content_type="application/zip",
            origin_url=url,
            row_count=total_rows,
            is_synthetic=False,
            checksum_sha256=downloaded.checksum_sha256,
            extra_metadata={
                "total_csv_members": len(csv_members),
                "validation_sample_stations": max_sample,
            },
        )

    def validate(self, artifact: ExtractedArtifact) -> list[SchemaCheck]:
        is_zip = zipfile.is_zipfile(artifact.local_path)
        if not is_zip:
            return [
                SchemaCheck(
                    rule_name="valid_zip_archive",
                    passed=False,
                    severity="critical",
                    details={"error": "Arquivo baixado não é um ZIP válido."},
                )
            ]

        sample_limit = int(artifact.extra_metadata.get("validation_sample_stations", 15))
        valid_stations = 0
        invalid_stations: list[str] = []
        invalid_coords = 0
        sampled_rows = 0

        with zipfile.ZipFile(artifact.local_path, "r") as zf:
            csv_members = [m for m in zf.namelist() if m.upper().endswith(".CSV")]
            for member in csv_members[:sample_limit]:
                summary, ok = parse_inmet_csv_stream(zf.read(member), member)
                sampled_rows += summary.row_count
                if ok:
                    valid_stations += 1
                else:
                    invalid_stations.append(member)
                if (
                    summary.latitude is None
                    or summary.longitude is None
                    or not (-34.0 <= summary.latitude <= 6.0)
                    or not (-74.5 <= summary.longitude <= -34.0)
                ):
                    invalid_coords += 1

        return [
            SchemaCheck(
                rule_name="zip_contains_station_csvs",
                passed=len(csv_members) > 0,
                severity="critical",
                total_rows=sampled_rows,
                details={"total_station_csvs": len(csv_members)},
            ),
            SchemaCheck(
                rule_name="inmet_8line_header_and_columns",
                passed=valid_stations > 0 and len(invalid_stations) == 0,
                severity="critical",
                failed_rows=len(invalid_stations),
                total_rows=valid_stations + len(invalid_stations),
                details={
                    "valid_sampled_stations": valid_stations,
                    "invalid_sampled_stations": invalid_stations[:5],
                },
            ),
            SchemaCheck(
                rule_name="station_coordinates_within_brazil",
                passed=invalid_coords == 0,
                severity="warning",
                failed_rows=invalid_coords,
                total_rows=valid_stations + len(invalid_stations),
                details={"stations_out_of_bounds": invalid_coords},
            ),
        ]
