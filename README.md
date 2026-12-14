# TUPAN — Energy Intelligence Platform

Plataforma de Engenharia de Dados **local-first** e **cloud-agnostic** voltada à integração de dados públicos brasileiros de geração elétrica (ONS, ANEEL/SIGA) com dados meteorológicos e hidrológicos (INMET, ERA5/Copernicus, ANA), com **Cloud Lakehouse Adapter opcional para Databricks Free Edition** (Unity Catalog + Delta Lake + dbt multi-target).

## Status das Fases de Implementação

| Fase | Escopo | Status |
|---|---|---|
| **Fase 1** | Repositório, Docker Compose (`core`: PostgreSQL + MinIO), schemas de metadados, `tupan.common`, scripts, backup e adaptador opcional Databricks (`ADR-002`) | **Implementado** |
| **Fase 2** | Conectores independentes ONS, ANEEL/SIGA e INMET com investigação real, checkpoints, retry exponencial e linhagem | **Implementado** |
| **Fase 3** | Camadas Bronze, Silver e Gold em Parquet, motor de qualidade, consultas DuckDB e projeto `dbt` multi-target (`local_duckdb` + `databricks_free`) | **Implementado** |
| **Fase 4** | Orquestração Apache Airflow (`LocalExecutor`) | Planejado |
| **Fase 5** | Apache Kafka KRaft (broker único), produtor de replay histórico e consumidor | Planejado |
| **Fase 6** | FastAPI REST, Prometheus e Grafana | Planejado |
| **Fase 7** | Spark local sob demanda, testes avançados, otimização e documentação completa | Planejado |

## Requisitos de Hardware e Orçamento

* **Alvo de referência:** Intel Core i5 3ª geração, 16 GB RAM, Linux 64-bit, Docker Engine + Docker Compose v2.
* **Serviços ativos (`core`):** PostgreSQL (`512 MB` RAM / `1.0` CPU) + MinIO (`512 MB` RAM / `1.0` CPU) = **1 GB RAM máximo**.
* **Compute analítico sob demanda:** DuckDB embarcado em Python (`memory_limit=2GB`, `threads=2`, *spill-to-disk* em `data/.duckdb_tmp`).

## Inicialização Rápida (Linux)

```bash
./scripts/bootstrap.sh
# Edite .env substituindo TODOS os valores CHANGE_ME_*
make install-dev
make validate-compose
make up-core
make test
```

## Execução dos Pipelines (Fases 2 e 3)

```bash
# 1. Smoke test completo em modo sintético isolado
make ingest-synthetic-smoke
make phase3-e2e DATA_MODE=synthetic

# 2. Execução sobre dados reais já ingeridos no MinIO (tupan-bronze)
make phase3-e2e DATA_MODE=real
```

Consulte o modelo dimensional completo em `docs/data_dictionary/analytical_model.md` e as decisões arquiteturais em `docs/architecture/adr/`.
