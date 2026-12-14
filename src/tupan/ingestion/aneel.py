"""Conector ANEEL / SIGA (Sistema de Informações de Geração da ANEEL).

Resolve dinamicamente a URL do arquivo CSV oficial via API CKAN da ANEEL
(com fallback para o recurso validado) e valida integridade cadastral por
streaming sem carregar o arquivo inteiro em memória.
"""

from __future__ import annotations

import csv
from pathlib import Path
from typing import Any

from tupan.common.config import Settings
from tupan.common.db import DatabaseClient
from tupan.common.logging import get_logger
from tupan.common.storage import ObjectStorageClient, compute_file_sha256
from tupan.ingestion.base import BaseConnector, ExtractedArtifact, IngestionRequest, SchemaCheck
from tupan.ingestion.http_client import HttpDownloadError, ResilientHttpClient

logger = get_logger(__name__)

_REQUIRED_SIGA_COLUMNS = frozenset(
    {
        "DatGeracaoConjuntoDados",
        "NomEmpreendimento",
        "CodCEG",
        "SigUFPrincipal",
        "SigTipoGeracao",
        "DscFaseUsina",
        "MdaPotenciaOutorgadaKw",
        "MdaPotenciaFiscalizadaKw",
        "NumCoordNEmpreendimento",
        "NumCoordEEmpreendimento",
    }
)


class ANEELSigaConnector(BaseConnector):
    """Adaptador independente para o cadastro de usinas ANEEL/SIGA."""

    source_name = "aneel_siga"
    dataset_name = "siga_empreendimentos"
    schema_version = "aneel_siga_v1_1"

    ckan_api_base = "https://dadosabertos.aneel.gov.br/api/3/action"
    ckan_package_id = "siga-sistema-de-informacoes-de-geracao-da-aneel"
    target_resource_name = "siga-empreendimentos-geracao.csv"
    fallback_csv_url = (
        "https://dadosabertos.aneel.gov.br/dataset/"
        "6d90b77c-c5f5-4d81-bdec-7bc619494bb9/resource/"
        "11ec447d-698d-4ab8-977f-b424d5deee6a/download/siga-empreendimentos-geracao.csv"
    )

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

    def _discover_csv_url(self, client: ResilientHttpClient) -> tuple[str, str]:
        package_url = f"{self.ckan_api_base}/package_show"
        try:
            payload = client.get_json(package_url, params={"id": self.ckan_package_id})
        except HttpDownloadError:
            logger.warning("CKAN ANEEL indisponível; usando URL fallback validada.")
            return self.fallback_csv_url, self.target_resource_name

        resources: list[dict[str, Any]] = payload.get("result", {}).get("resources", [])
        for res in resources:
            name = str(res.get("name", "")).lower()
            url = str(res.get("url", ""))
            if name == self.target_resource_name or url.lower().endswith(
                self.target_resource_name
            ):
                return url, self.target_resource_name

        return self.fallback_csv_url, self.target_resource_name

    def _detect_encoding(self, path: Path) -> str:
        raw_sample = path.read_bytes()[:8192]
        try:
            raw_sample.decode("utf-8-sig")
            return "utf-8-sig"
        except UnicodeDecodeError:
            return "latin-1"

    def _generate_synthetic_csv(self, partition_key: str, work_dir: Path) -> ExtractedArtifact:
        """Gera CSV sintético reproduzível seguindo exatamente as colunas do SIGA."""
        filename = f"SYNTHETIC_siga_empreendimentos_{partition_key}.csv"
        dest = work_dir / filename
        headers = [
            "DatGeracaoConjuntoDados",
            "NomEmpreendimento",
            "IdeNucleoCEG",
            "CodCEG",
            "SigUFPrincipal",
            "SigTipoGeracao",
            "DscFaseUsina",
            "DscOrigemCombustivel",
            "DscFonteCombustivel",
            "DscTipoOutorga",
            "NomFonteCombustivel",
            "DatEntradaOperacao",
            "MdaPotenciaOutorgadaKw",
            "MdaPotenciaFiscalizadaKw",
            "MdaGarantiaFisicaKw",
            "IdcGeracaoQualificada",
            "NumCoordNEmpreendimento",
            "NumCoordEEmpreendimento",
            "DatInicioVigencia",
            "DatFimVigencia",
            "DscPropriRegimePariticipacao",
            "DscSubBacia",
            "DscMuninicpios",
        ]
        rows = [
            [
                "2026-12-01",
                "USINA_SINTETICA_UHE_MG_01",
                "000001",
                "UHE.PH.MG.000001-0.01",
                "MG",
                "UHE",
                "Operação",
                "Hídrica",
                "Potencial hidráulico",
                "Concessão",
                "Potencial hidráulico",
                "2010-05-01",
                "500000,00",
                "500000,00",
                "280000,00",
                "Não",
                "-19,7483",
                "-47,9319",
                "2010-01-01",
                "2045-01-01",
                "100% Sintética Energia S.A. (PIE)",
                "Rio Grande",
                "Uberaba - MG",
            ],
            [
                "2026-12-01",
                "USINA_SINTETICA_UFV_BA_01",
                "000002",
                "UFV.RS.BA.000002-0.01",
                "BA",
                "UFV",
                "Operação",
                "Solar",
                "Radiação solar",
                "Autorização",
                "Radiação solar",
                "2022-08-15",
                "150000,00",
                "150000,00",
                "42000,00",
                "Não",
                "-13,2540",
                "-43,4169",
                "2020-01-01",
                "2055-01-01",
                "100% Sintética Solar S.A. (PIE)",
                "São Francisco",
                "Bom Jesus da Lapa - BA",
            ],
        ]
        with dest.open("w", encoding="latin-1", newline="") as handle:
            writer = csv.writer(handle, delimiter=";")
            writer.writerow(headers)
            writer.writerows(rows)

        return ExtractedArtifact(
            local_path=dest,
            filename=filename,
            file_format="csv",
            content_type="text/csv",
            origin_url=f"synthetic://aneel/siga/{partition_key}",
            row_count=len(rows),
            is_synthetic=True,
            checksum_sha256=compute_file_sha256(dest),
        )

    def extract(self, request: IngestionRequest, work_dir: Path) -> ExtractedArtifact:
        if request.synthetic:
            return self._generate_synthetic_csv(request.partition_key, work_dir)

        own_client = self._http is None
        client = self._http or ResilientHttpClient(timeout_seconds=60.0, max_retries=4)
        try:
            url, filename = self._discover_csv_url(client)
            dest = work_dir / filename
            downloaded = client.download_to_file(url, dest)
        finally:
            if own_client:
                client.close()

        encoding = self._detect_encoding(dest)
        with dest.open("r", encoding=encoding, newline="") as handle:
            reader = csv.reader(handle, delimiter=";")
            next(reader, None)
            row_count = sum(1 for _ in reader)

        return ExtractedArtifact(
            local_path=dest,
            filename=filename,
            file_format="csv",
            content_type="text/csv",
            origin_url=url,
            row_count=row_count,
            is_synthetic=False,
            checksum_sha256=downloaded.checksum_sha256,
            extra_metadata={"detected_encoding": encoding},
        )

    def validate(self, artifact: ExtractedArtifact) -> list[SchemaCheck]:
        encoding = str(
            artifact.extra_metadata.get("detected_encoding")
            or self._detect_encoding(artifact.local_path)
        )
        with artifact.local_path.open("r", encoding=encoding, newline="") as handle:
            reader = csv.DictReader(handle, delimiter=";")
            fieldnames = {col.strip() for col in (reader.fieldnames or [])}
            missing = sorted(_REQUIRED_SIGA_COLUMNS - fieldnames)

            total_rows = 0
            missing_ceg = 0
            for row in reader:
                total_rows += 1
                if not (row.get("CodCEG") or "").strip():
                    missing_ceg += 1

        return [
            SchemaCheck(
                rule_name="file_non_empty",
                passed=total_rows > 0,
                severity="critical",
                total_rows=total_rows,
                details={"row_count": total_rows, "encoding": encoding},
            ),
            SchemaCheck(
                rule_name="required_columns_present",
                passed=len(missing) == 0,
                severity="critical",
                total_rows=total_rows,
                details={"missing_columns": missing},
            ),
            SchemaCheck(
                rule_name="ceg_identifier_completeness",
                passed=missing_ceg == 0,
                severity="warning",
                failed_rows=missing_ceg,
                total_rows=total_rows,
                details={"rows_without_ceg": missing_ceg},
            ),
        ]
