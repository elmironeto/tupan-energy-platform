# TUPAN — Energy Intelligence Platform

Plataforma de Engenharia de Dados **local-first** e **cloud-agnostic** voltada à integração de dados públicos brasileiros de geração elétrica (ONS, ANEEL/SIGA) com dados meteorológicos e hidrológicos (INMET, ERA5/Copernicus, ANA), com **Cloud Lakehouse Adapter opcional para Databricks Free Edition** (Unity Catalog + Delta Lake + dbt multi-target).

## Status das Fases de Implementação

| Fase | Escopo | Status |
|---|---|---|
| **Fase 1** | Repositório, Docker Compose (`core`: PostgreSQL + MinIO), schemas de metadados, `tupan.common`, scripts, backup e adaptador opcional Databricks (`ADR-002`) | **Implementado** |
| **Fase 2** | Conectores independentes ONS, ANEEL/SIGA e INMET (com investigação real de acesso) | Planejado |
| **Fase 3** | Camadas Bronze, Silver, Gold em Parquet/Delta, DuckDB e `dbt` multi-target (`local_duckdb` + `databricks_free`) | Planejado |
| **Fase 4** | Orquestração Apache Airflow (`LocalExecutor`) | Planejado |
| **Fase 5** | Apache Kafka KRaft (broker único), produtor de replay histórico e consumidor | Planejado |
| **Fase 6** | FastAPI REST, Prometheus e Grafana | Planejado |
| **Fase 7** | Spark local sob demanda, testes avançados, otimização e documentação completa | Planejado |

## Requisitos de Hardware e Orçamento (Fase 1)

* **Alvo de referência:** Intel Core i5 3ª geração, 16 GB RAM, Linux 64-bit, Docker Engine + Docker Compose v2.
* **Consumo máximo configurado na Fase 1 (`core`):** PostgreSQL (`512 MB` RAM / `1.0` CPU) + MinIO (`512 MB` RAM / `1.0` CPU) = **1 GB RAM máximo**.

## Inicialização Rápida (Linux)

```bash
./scripts/bootstrap.sh
# Edite .env substituindo TODOS os valores CHANGE_ME_*
make install-dev
# Opcional: para habilitar o adaptador Databricks Free Edition
# make install-databricks
make validate-compose
make up-core
make test
```

## Ativação do Adaptador Databricks Free Edition (Opcional)

1. Execute `sql/databricks/00_setup_unity_catalog.sql` no SQL Editor do seu workspace Databricks Free Edition.
2. Instale o extra opcional: `make install-databricks`.
3. Configure no `.env`: `DATABRICKS_ENABLED=true`, `DATABRICKS_HOST`, `DATABRICKS_TOKEN` e `DATABRICKS_HTTP_PATH`.
4. Consulte `docs/architecture/adr/ADR-002-databricks-free-edition-adapter.md` para detalhes de cotas e limites.
