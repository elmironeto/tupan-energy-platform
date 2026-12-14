# Investigação de Fontes Públicas — Fase 2 (ONS, ANEEL/SIGA e INMET)

## 1. ONS — Operador Nacional do Sistema Elétrico
* **Portal:** `https://dados.ons.org.br/` (CKAN + AWS Open Data Sponsorship)
* **Geração por Usina (`geracao-usina-2`):**
  * **S3 público:** `https://ons-aws-prod-opendata.s3.amazonaws.com/dataset/geracao_usina_2_ho/`
  * **Arquivos:** `GERACAO_USINA-2_YYYY_MM.parquet` (2022 em diante) e `GERACAO_USINA-2_YYYY.parquet` (até 2021). Também publicado em CSV (`UTF-8`, `;`).
  * **Colunas verificadas:** `din_instante`, `id_subsistema`, `nom_subsistema`, `id_estado`, `nom_estado`, `cod_modalidadeoperacao`, `nom_tipousina`, `nom_tipocombustivel`, `nom_usina`, `id_ons`, `ceg`, `val_geracao`.
  * **Atenção temporal:** `din_instante` reflete hora de operação no Brasil (`America/Sao_Paulo`); preservado intacto na Bronze e normalizado para UTC na camada Silver (Fase 3).
* **Fator de Capacidade Eólica e Solar (`fator-capacidade-2`):**
  * **Nota de investigação:** O portal ONS publica a versão 2.0 sob o slug `fator-capacidade-2` (`dataset/fator_capacidade_2_di/`), atualizado diariamente às 12h e 19h.
  * **Colunas verificadas:** `din_instante`, `id_subsistema`, `nom_subsistema`, `id_estado`, `nom_estado`, `val_geracaoprogramada`, `val_geracaoverificada`, `val_capacidadeinstalada`, `val_fatorcapacidade`.

## 2. ANEEL — SIGA (Sistema de Informações de Geração)
* **Portal:** `https://dadosabertos.aneel.gov.br/dataset/siga-sistema-de-informacoes-de-geracao-da-aneel`
* **Acesso:** Descoberta dinâmica via API CKAN (`package_show`) do recurso `siga-empreendimentos-geracao.csv` (~7,4 MiB), com fallback para a URL direta validada.
* **Encoding e delimitador:** CSV separado por `;`, decimais com vírgula, encoding `latin-1`/`utf-8-sig`.
* **Particularidades de schema preservadas:** `DscPropriRegimePariticipacao` e `DscMuninicpios` contêm erros tipográficos no schema oficial da ANEEL; mantidos intactos na Bronze e padronizados na Silver.

## 3. INMET — Dados Históricos de Estações Automáticas (BDMEP)
* **Acesso:** `https://portal.inmet.gov.br/uploads/dadoshistoricos/{year}.zip`.
* **Estrutura interna:** Um arquivo CSV por estação automática (`ISO-8859-1`, delimitador `;`, decimal `,`), com **8 linhas iniciais de metadados** (`REGIAO`, `UF`, `ESTACAO`, `CODIGO (WMO)`, `LATITUDE`, `LONGITUDE`, `ALTITUDE`, `DATA DE FUNDACAO`) antes do cabeçalho tabular (`Data;Hora UTC;...`).
* **Variação histórica:** A acentuação e as unidades do cabeçalho variam ligeiramente entre anos; o validador da Fase 2 normaliza rótulos apenas em memória para conferência, preservando o ZIP bruto intacto na Bronze.

## 4. Política de Dados Sintéticos
Quando executados com `--synthetic`, os conectores gravam exclusivamente sob `s3://tupan-bronze/synthetic/...`, registram `is_synthetic = TRUE` em `metadata.data_lineage` e isolam checkpoints com prefixo `synthetic:`.
