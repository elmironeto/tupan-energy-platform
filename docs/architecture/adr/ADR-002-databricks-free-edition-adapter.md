# ADR-002: Incorporação do Databricks Free Edition como Cloud Lakehouse Adapter Opcional

* **Status:** Aceito
* **Data:** 2026-12-08
* **Contexto:** O TUPAN é projetado com arquitetura local-first (Intel Core i5 3ª geração, 16 GB RAM) e agnostismo de nuvem (ADR-001). Para demonstrar portabilidade real de pipelines Medallion, governança com Unity Catalog, Delta Lake e dbt multi-engine sem custos de nuvem, avaliou-se o uso do **Databricks Free Edition** (substituto do antigo Community Edition).

## Decisão
1. Manter o núcleo local (**PostgreSQL + MinIO + DuckDB + Airflow LocalExecutor + Kafka KRaft + FastAPI**) 100% funcional sem dependência do Databricks (`DATABRICKS_ENABLED=false` por padrão).
2. Adotar o **Databricks Free Edition** como um **adaptador opcional de processamento e serving analítico** para as camadas Silver e Gold, espelhando partições Parquet selecionadas da camada Bronze local para um **Unity Catalog Volume** (`/Volumes/<catalog>/bronze/landing`).
3. Utilizar o `databricks-sdk` em dependência opcional (`[project.optional-dependencies].databricks`) via `WorkspaceClient.files.upload`, mantendo o controle de checkpoints, checksums SHA-256 e flag explícita `is_synthetic` no PostgreSQL local.
4. Estruturar o projeto `dbt` com dois alvos em `profiles.yml`:
   * `local_duckdb` (padrão local sobre MinIO/Parquet);
   * `databricks_free` (execução serverless via SQL Warehouse 2X-Small sobre tabelas Delta).
5. Manter ingestão de fontes públicas (ONS, ANEEL/SIGA, INMET, ANA, ERA5), Kafka e FastAPI estritamente locais devido às restrições de rede de saída, cotas diárias serverless e desligamento automático de Databricks Apps no plano gratuito.

## Consequências
* **Positivas:** Comprova portabilidade arquitetural entre motor local (DuckDB) e Lakehouse em nuvem (Delta Lake/Unity Catalog); alivia carga de memória no Core i5 em transformações PySpark maiores; adiciona vitrine analítica nativa (AI/BI Dashboards e Genie).
* **Trade-offs e Limites:** Sujeito a cotas diárias de uso justo (fair usage) e timeouts em tarefas serverless; exige sincronização particionada por mês/dataset em vez de backfills monolíticos; restrito a uso educacional e portfólio (não comercial).
