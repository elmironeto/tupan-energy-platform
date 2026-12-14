"""Conector ONS Dados Abertos (geracao-usina-2 e fator-capacidade-2).

Descobre recursos dinamicamente via API CKAN do ONS com fallback determinístico
para o bucket público AWS Open Data (ons-aws-prod-opendata), validando schemas
reais em Parquet (sem carregar o arquivo completo na RAM) ou CSV UTF-8.
"""

from __future__ import annotations

import csv
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from tupan.common.config import Settings
from tupan.common.db import DatabaseClient
from tupan.common.logging import get_logger
from tupan.common.storage import ObjectStorageClient, compute_file_sha256
from tupan.ingestion.base import BaseConnector, ExtractedArtifact, IngestionRequest, SchemaCheck
from tupan.ingestion.http_client import HttpDownloadError, ResilientHttpClient

logger = get_logger(__name__)

_PARTITION_PATTERN = re.compile(r"^(?P<year>\d{4})(?:-(?P<month>0[1-9]|1[0-2]))?$")


@dataclass(frozen=True)
class ONSDatasetSpec:
    """Especificação verificada de um dataset público do ONS."""

    dataset_name: str
    ckan_package_id: str
    s3_prefix: str
    monthly_template: str
    yearly_template: str
    yearly_cutoff_year: int
    schema_version: str
    required_columns: frozenset[str]


ONS_DATASETS: dict[str, ONSDatasetSpec] = {
    "geracao_usina": ONSDatasetSpec(
        dataset_name="geracao_usina",
        ckan_package_id="geracao-usina-2",
        s3_prefix="geracao_usina_2_ho",
        monthly_template="GERACAO_USINA-2_{year}_{month}.parquet",
        yearly_template="GERACAO_USINA-2_{year}.parquet",
        yearly_cutoff_year=2021,
        schema_version="ons_geracao_usina_v2",
        required_columns=frozenset(
            {
                "din_instante",
                "id_subsistema",
                "nom_subsistema",
                "id_estado",
                "nom_tipousina",
                "nom_usina",
                "id_ons",
                "ceg",
                "val_geracao",
            }
        ),
    ),
    "fator_capacidade": ONSDatasetSpec(
        dataset_name="fator_capacidade",
        ckan_package_id="fator-capacidade-2",
        s3_prefix="fator_capacidade_2_di",
        monthly_template="FATOR_CAPACIDADE-2_{year}_{month}.parquet",
        yearly_template="FATOR_CAPACIDADE_{year}.parquet",
        yearly_cutoff_year=2023,
        schema_version="ons_fator_capacidade_v2",
        required_columns=frozenset(
            {
                "din_instante",
                "id_subsistema",
                "id_estado",
                "val_geracaoprogramada",
                "val_geracaoverificada",
                "val_capacidadeinstalada",
                "val_fatorcapacidade",
            }
        ),
    ),
}


class ONSConnector(BaseConnector):
    """Adaptador independente para datasets de geração e fator de capacidade do ONS."""

    source_name = "ons"
    ckan_api_base = "https://dados.ons.org.br/api/3/action"
    s3_opendata_base = "https://ons-aws-prod-opendata.s3.amazonaws.com/dataset"

    def __init__(
        self,
        *,
        dataset: str,
        settings: Settings,
        storage: ObjectStorageClient,
        db: DatabaseClient,
        http_client: ResilientHttpClient | None = None,
    ) -> None:
        if dataset not in ONS_DATASETS:
            raise ValueError(
                f"Dataset ONS não suportado: '{dataset}'. "
                f"Opções válidas: {sorted(ONS_DATASETS)}"
            )
        super().__init__(settings=settings, storage=storage, db=db)
        self._spec = ONS_DATASETS[dataset]
        self.dataset_name = self._spec.dataset_name
        self.schema_version = self._spec.schema_version
        self._http = http_client

    def _parse_partition(self, partition_key: str) -> tuple[int, str | None]:
        match = _PARTITION_PATTERN.match(partition_key)
        if not match:
            raise ValueError(
                f"Partição ONS inválida: '{partition_key}'. Use 'YYYY-MM' ou 'YYYY'."
            )
        return int(match.group("year")), match.group("month")

    def build_direct_s3_url(self, partition_key: str) -> tuple[str, str]:
        """Constrói URL pública verificada no bucket AWS Open Data do ONS."""
        year, month = self._parse_partition(partition_key)
        if month is None or year <= self._spec.yearly_cutoff_year:
            filename = self._spec.yearly_template.format(year=year)
        else:
            filename = self._spec.monthly_template.format(year=year, month=month)
        url = f"{self.s3_opendata_base}/{self._spec.s3_prefix}/{filename}"
        return url, filename

    def _discover_ckan_resource_url(
        self,
        client: ResilientHttpClient,
        partition_key: str,
    ) -> tuple[str, str] | None:
        """Consulta CKAN do ONS preferindo recurso Parquet para a partição alvo."""
        year, month = self._parse_partition(partition_key)
        tokens = [f"{year}_{month}", f"{year}-{month}"] if month else [str(year)]
        package_url = f"{self.ckan_api_base}/package_show"
        try:
            payload = client.get_json(package_url, params={"id": self._spec.ckan_package_id})
        except HttpDownloadError:
            logger.warning("CKAN ONS indisponível; usando fallback direto para S3 Open Data.")
            return None

        resources: list[dict[str, Any]] = payload.get("result", {}).get("resources", [])
        candidates: list[tuple[int, str, str]] = []
        for res in resources:
            res_url = str(res.get("url", ""))
            res_fmt = str(res.get("format", "")).lower()
            if any(tok in res_url for tok in tokens):
                if res_url.lower().endswith(".parquet") or res_fmt == "parquet":
                    candidates.append((0, res_url, Path(res_url).name))
                elif res_url.lower().endswith(".csv") or res_fmt == "csv":
                    candidates.append((1, res_url, Path(res_url).name))

        if not candidates:
            return None
        candidates.sort(key=lambda item: item[0])
        _, best_url, best_name = candidates[0]
        return best_url, best_name

    def _generate_synthetic_parquet(self, partition_key: str, work_dir: Path) -> ExtractedArtifact:
        """Gera arquivo Parquet sintético reproduzível com schema real do ONS."""
        year, month = self._parse_partition(partition_key)
        month_str = month or "01"
        base_ts = f"{year}-{month_str}-01"

        if self.dataset_name == "geracao_usina":
            table = pa.table(
                {
                    "din_instante": [
                        f"{base_ts} 00:00:00",
                        f"{base_ts} 01:00:00",
                        f"{base_ts} 02:00:00",
                    ],
                    "id_subsistema": ["SE", "NE", "NE"],
                    "nom_subsistema": ["Sudeste/Centro-Oeste", "Nordeste", "Nordeste"],
                    "id_estado": ["MG", "BA", "RN"],
                    "nom_estado": ["Minas Gerais", "Bahia", "Rio Grande do Norte"],
                    "cod_modalidadeoperacao": ["TIPO I", "TIPO I", "TIPO I"],
                    "nom_tipousina": ["HIDROELÉTRICA", "FOTOVOLTAICA", "EÓLICA"],
                    "nom_tipocombustivel": ["Hidráulica", "Fotovoltaica", "Eólica"],
                    "nom_usina": [
                        "USINA_SINTETICA_UHE_MG_01",
                        "USINA_SINTETICA_UFV_BA_01",
                        "USINA_SINTETICA_EOL_RN_01",
                    ],
                    "id_ons": ["SYN_UHE_01", "SYN_UFV_01", "SYN_EOL_01"],
                    "ceg": [
                        "UHE.PH.MG.000001-0.01",
                        "UFV.RS.BA.000002-0.01",
                        "EOL.CV.RN.000003-0.01",
                    ],
                    "val_geracao": [420.5, 0.0, 185.2],
                }
            )
            filename = f"SYNTHETIC_GERACAO_USINA-2_{year}_{month_str}.parquet"
        else:
            table = pa.table(
                {
                    "din_instante": [f"{base_ts} 12:00:00", f"{base_ts} 13:00:00"],
                    "id_subsistema": ["NE", "NE"],
                    "nom_subsistema": ["Nordeste", "Nordeste"],
                    "id_estado": ["BA", "RN"],
                    "nom_estado": ["Bahia", "Rio Grande do Norte"],
                    "nom_usina": ["CONJ_SINTETICO_UFV_BA", "CONJ_SINTETICO_EOL_RN"],
                    "val_geracaoprogramada": [110.0, 160.0],
                    "val_geracaoverificada": [105.6, 152.0],
                    "val_capacidadeinstalada": [150.0, 200.0],
                    "val_fatorcapacidade": [0.704, 0.76],
                }
            )
            filename = f"SYNTHETIC_FATOR_CAPACIDADE-2_{year}_{month_str}.parquet"

        dest = work_dir / filename
        pq.write_table(table, dest, compression="snappy")
        return ExtractedArtifact(
            local_path=dest,
            filename=filename,
            file_format="parquet",
            content_type="application/octet-stream",
            origin_url=f"synthetic://ons/{self.dataset_name}/{partition_key}",
            row_count=int(table.num_rows),
            is_synthetic=True,
            checksum_sha256=compute_file_sha256(dest),
        )

    def extract(self, request: IngestionRequest, work_dir: Path) -> ExtractedArtifact:
        if request.synthetic:
            return self._generate_synthetic_parquet(request.partition_key, work_dir)

        own_client = self._http is None
        client = self._http or ResilientHttpClient(timeout_seconds=45.0, max_retries=4)
        try:
            discovered = self._discover_ckan_resource_url(client, request.partition_key)
            url, filename = discovered or self.build_direct_s3_url(request.partition_key)
            dest = work_dir / filename
            downloaded = client.download_to_file(url, dest)
        finally:
            if own_client:
                client.close()

        is_parquet = filename.lower().endswith(".parquet")
        file_format = "parquet" if is_parquet else "csv"
        row_count = self._count_rows(dest, file_format)
        return ExtractedArtifact(
            local_path=dest,
            filename=filename,
            file_format=file_format,
            content_type=downloaded.content_type,
            origin_url=url,
            row_count=row_count,
            is_synthetic=False,
            checksum_sha256=downloaded.checksum_sha256,
        )

    def _count_rows(self, path: Path, file_format: str) -> int:
        if file_format == "parquet":
            pf = pq.ParquetFile(path)
            return int(pf.metadata.num_rows)
        with path.open("r", encoding="utf-8-sig", newline="") as handle:
            reader = csv.reader(handle, delimiter=";")
            next(reader, None)
            return sum(1 for _ in reader)

    def validate(self, artifact: ExtractedArtifact) -> list[SchemaCheck]:
        checks: list[SchemaCheck] = []
        size_bytes = artifact.local_path.stat().st_size
        checks.append(
            SchemaCheck(
                rule_name="file_non_empty",
                passed=size_bytes > 0 and artifact.row_count > 0,
                severity="critical",
                total_rows=artifact.row_count,
                details={"size_bytes": size_bytes, "row_count": artifact.row_count},
            )
        )

        present_columns: set[str]
        if artifact.file_format == "parquet":
            pf = pq.ParquetFile(artifact.local_path)
            present_columns = {str(name).lower() for name in pf.schema_arrow.names}
        else:
            with artifact.local_path.open("r", encoding="utf-8-sig", newline="") as handle:
                reader = csv.reader(handle, delimiter=";")
                header = next(reader, [])
                present_columns = {col.strip().lower() for col in header}

        missing = sorted(self._spec.required_columns - present_columns)
        checks.append(
            SchemaCheck(
                rule_name="required_columns_present",
                passed=len(missing) == 0,
                severity="critical",
                total_rows=artifact.row_count,
                details={
                    "missing_columns": missing,
                    "present_column_count": len(present_columns),
                },
            )
        )
        return checks
