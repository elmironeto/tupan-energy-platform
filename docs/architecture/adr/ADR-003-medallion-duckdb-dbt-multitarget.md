# ADR-003: Transformação Medallion Híbrida (Streaming Silver em Python/DuckDB + dbt Multi-Target)

* **Status:** Aceito
* **Data:** 2026-12-14
* **Contexto:** As fontes reais da Fase 2 combinam formatos heterogêneos (Parquet ONS, CSV `latin-1` ANEEL e arquivos ZIP anuais do INMET de 200–300 MB com 8 linhas de cabeçalho por estação), sob teto rígido de 16 GB de RAM local e requisito de portabilidade para Databricks Free Edition (ADR-002).

## Decisão
1. Executar a camada **Bronze → Silver** em Python (`tupan.processing.silver`) combinando *streaming* via `pyarrow.ParquetWriter` (para ZIPs INMET) e DuckDB embarcado (`memory_limit=2GB`, `threads=2`, *spill-to-disk*) para deduplicação, normalização UTC e gravação em Parquet Snappy no bucket `tupan-silver`.
2. Executar a camada **Silver → Gold** em **dbt** com macros multi-engine (`dbt/macros/cross_engine.sql`), permitindo alternar via `--target local_duckdb` (lendo MinIO via `httpfs`) ou `--target databricks_free` (lendo Unity Catalog Delta Tables) sem reescrever regras de negócio.
3. Exportar os 10 marts Gold para `s3://tupan-gold/{real|synthetic}/model=<nome>/data.parquet` com registro de checksum e linhagem em `metadata.data_lineage`.

## Consequências
* **Positivas:** Mantém pico de memória abaixo de ~2.5 GB mesmo processando 1 ano inteiro de estações INMET reais; garante portabilidade SQL real entre DuckDB e Databricks; aplica testes de integridade referencial automáticos via `dbt build`.
* **Trade-offs:** Requer uma etapa explícita de exportação (`tupan-transform gold-export`) após `dbt build` no alvo `local_duckdb` para materializar os arquivos Parquet finais no MinIO.
