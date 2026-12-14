# High-Level Design (HLD) — TUPAN Energy Intelligence Platform

## 1. Propósito e Restrições
O TUPAN é projetado para operar integralmente em uma máquina Linux local (Intel Core i5 3ª geração, 16 GB de RAM) sem dependência obrigatória de serviços pagos em nuvem, mantendo portabilidade direta para AWS, GCP, Azure ou Databricks.

Restrições invioláveis:
* Sem Kubernetes, Trino, Redis ou Celery.
* Perfis Docker Compose isolados (`core`, `orchestration`, `streaming`, `processing`) para impedir exaustão de RAM.
* DuckDB opera como biblioteca Python em processo, nunca como daemon permanente.
* Spark local opera apenas sob demanda no perfil `processing`.
* O adaptador **Databricks Free Edition** (ADR-002) é estritamente opcional (`DATABRICKS_ENABLED=false` por padrão).

## 2. Arquitetura Medallion Dual-Engine (Local + Cloud Lakehouse Adapter)
* **Bronze (`tupan-bronze` / UC Volume opcional):** Dados brutos preservados sem alterações destrutivas, com versionamento habilitado no MinIO e separação obrigatória de namespaces (`real/` vs `synthetic/`) ao sincronizar para Unity Catalog Volumes.
* **Silver (`tupan-silver` / Delta Lake opcional):** Dados normalizados em UTC, validados contra regras de qualidade, deduplicados e com linhagem registrada no PostgreSQL.
* **Gold (`tupan-gold` / Delta Lake opcional):** Modelo dimensional analítico (`dim_*` e `fact_*`) materializado via **dbt multi-target** (`local_duckdb` ou `databricks_free`), preservando distâncias espaciais e separação rigorosa entre correlação e causalidade.

## 3. Separação de Responsabilidades
* **MinIO:** Armazenamento de objetos local (S3-compatível), fonte primária de verdade do ambiente local.
* **PostgreSQL:** Metadados operacionais (`metadata.*`), auditoria de qualidade (`quality.*`), catálogo (`catalog.*`), metadados do Airflow (`airflow` DB) e tabelas auxiliares da API.
* **Databricks Free Edition (Opcional):** Compute serverless para transformações Silver/Gold em Delta Lake, SQL Warehouse 2X-Small para alvo `dbt` em nuvem, AI/BI Dashboards e Genie.

## 4. Orçamento Planejado de Memória por Perfil (16 GB RAM Host)

| Perfil / Modo | Serviços | Teto RAM Local | Fase |
|---|---|---|---|
| `core` (atual) | PostgreSQL + MinIO | ~1.0 GB | Fase 1 |
| `core` (completo) | + FastAPI + Prometheus + Grafana | ~2.2 GB | Fase 6 |
| `orchestration` | Airflow (`LocalExecutor`) | ~2.5 GB | Fase 4 |
| `streaming` | Kafka KRaft (1 broker) | ~1.5 GB | Fase 5 |
| `processing` | Spark local (sob demanda) | ~3.0 GB | Fase 7 |
| `databricks_free` (opcional) | Serverless (nuvem) + cliente SDK local | ~0.1 GB local | ADR-002 / Fase 3+ |
