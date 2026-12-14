# ADR-001: Arquitetura Local-First com MinIO, PostgreSQL, DuckDB e Perfis Docker Compose

* **Status:** Aceito
* **Data:** 2026-11-19
* **Contexto:** O hardware de referência dispõe de Intel Core i5 de 3ª geração e 16 GB de RAM em Linux 64-bit, exigindo demonstração de práticas sênior de Engenharia de Dados sem exaurir memória nem depender de infraestrutura paga em nuvem.

## Decisão
1. Adotar **MinIO** (API S3) como camada de Object Storage local com arquivos **Apache Parquet** nas camadas Bronze, Silver e Gold.
2. Adotar **PostgreSQL 16.4 Alpine** com parâmetros conservadores (`shared_buffers=128MB`, teto `512M`) para metadados operacionais e backend futuro do Airflow `LocalExecutor`.
3. Adotar **DuckDB** embarcado em Python (sem daemon) e **dbt-duckdb** em vez de Trino ou data warehouses pesados.
4. Segmentar serviços em perfis Docker Compose (`core`, `orchestration`, `streaming`, `processing`) e vincular todas as portas administrativas exclusivamente a `127.0.0.1`.
5. Criar política IAM dedicada (`tupan-app-rw`) no MinIO para que a aplicação Python nunca utilize credenciais root.

## Consequências
* **Positivas:** Consumo inicial abaixo de 1 GB de RAM; zero lock-in de nuvem; alta reprodutibilidade em ambiente Linux limpo; separação clara entre compute e storage.
* **Trade-offs:** Concorrência analítica e paralelismo são limitados ao hardware local; perfis pesados (`streaming`, `processing`) devem ser ativados sob demanda em vez de simultaneamente.
