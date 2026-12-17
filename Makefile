SHELL := /bin/bash
.DEFAULT_GOAL := help

PYTHON ?= .venv/bin/python
PYTEST ?= .venv/bin/pytest
RUFF ?= .venv/bin/ruff
MYPY ?= .venv/bin/mypy
INGEST ?= .venv/bin/tupan-ingest
TRANSFORM ?= .venv/bin/tupan-transform
DBT ?= .venv/bin/dbt\nDBT_DBX ?= .venv-databricks/bin/dbt
DBT_DBX ?= .venv-databricks/bin/dbt
DATA_MODE ?= real
COMPOSE_AIRFLOW ?= docker compose -f docker-compose.yml -f docker-compose.airflow.yml

.PHONY: help bootstrap validate-compose up-core down logs health backup restore \
        install-dev install-databricks test test-unit test-quality test-integration \
        lint typecheck ingest-synthetic-smoke transform-silver dbt-build-local \
        dbt-build-databricks export-gold phase3-e2e

help: ## Exibe os comandos disponíveis
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | \
		awk 'BEGIN {FS = ":.*?## "}; {printf "\033[36m%-24s\033[0m %s\n", $$1, $$2}'

bootstrap: ## Valida pré-requisitos, ajusta permissões e prepara diretórios/.env
	@./scripts/bootstrap.sh

install-dev: ## Cria venv Python 3.11 e instala o pacote tupan + dependências dev
	@python3.11 -m venv .venv
	@.venv/bin/pip install --upgrade pip==24.2
	@.venv/bin/pip install -e ".[dev]"

install-databricks: ## Instala também extras opcionais Databricks (SDK + dbt-databricks)
	@.venv/bin/pip install -e ".[dev,databricks]"

validate-compose: ## Valida a sintaxe e variáveis do docker-compose.yml
	@docker compose --profile core config --quiet
	@echo "[OK] docker-compose.yml válido para o perfil core."

up-core: ## Inicia o perfil CORE (PostgreSQL + MinIO + provisionamento de buckets)
	@./scripts/up.sh core

down: ## Para todos os containers ativos preservando volumes
	@./scripts/down.sh

logs: ## Acompanha logs do perfil CORE
	@docker compose --profile core logs -f --tail=100

health: ## Verifica saúde dos containers, PostgreSQL e MinIO
	@./scripts/healthcheck.sh

backup: ## Executa backup consistente do PostgreSQL e buckets MinIO
	@./scripts/backup.sh

restore: ## Restaura backup (uso: make restore BACKUP_DIR=backups/YYYYMMDD_HHMMSS)
	@./scripts/restore.sh "$(BACKUP_DIR)"

ingest-synthetic-smoke: ## Executa smoke test dos 3 conectores em modo sintético no MinIO/PG
	@$(INGEST) --source ons --dataset geracao_usina --partition 2026-11 --synthetic --force
	@$(INGEST) --source ons --dataset fator_capacidade --partition 2026-11 --synthetic --force
	@$(INGEST) --source aneel --partition 2026-12-01 --synthetic --force
	@$(INGEST) --source inmet --partition 2026 --synthetic --force

transform-silver: ## Transforma Bronze -> Silver Parquet (DATA_MODE=real ou synthetic)
	@$(TRANSFORM) silver --mode $(DATA_MODE)

dbt-build-local: ## Executa dbt build (staging->intermediate->marts + testes) no DuckDB local
	@set -a && source .env && set +a && \
		mkdir -p data/.duckdb_tmp && \
		if [ ! -f dbt/profiles.yml ]; then cp dbt/profiles.yml.example dbt/profiles.yml; fi && \
		$(DBT) build --project-dir dbt --profiles-dir dbt --target local_duckdb \
			--vars '{"tupan_data_mode": "$(DATA_MODE)"}'

sync-databricks: ## Sincroniza recorte Silver (MinIO) -> Unity Catalog (SLICE_YM=2024-01)
	@set -a && source .env && set +a && \
		$(TRANSFORM) databricks-sync --mode $(DATA_MODE) $(if $(SLICE_YM),--year-month $(SLICE_YM),)

dbt-build-databricks: ## Executa dbt build no alvo databricks_free (.venv-databricks)
	@set -a && source .env && set +a && \
		if [ ! -f dbt/profiles.yml ]; then cp dbt/profiles.yml.example dbt/profiles.yml; fi && \
		$(DBT_DBX) build --project-dir dbt --profiles-dir dbt --target databricks_free \
			--vars '{"tupan_data_mode": "$(DATA_MODE)"}'

export-gold: ## Exporta marts Gold do DuckDB para tupan-gold no MinIO e registra lineage
	@$(TRANSFORM) gold-export --mode $(DATA_MODE)

phase3-e2e: ## Executa pipeline completo Fase 3 (Silver -> dbt build -> Gold Parquet -> resumo)
	@$(MAKE) transform-silver DATA_MODE=$(DATA_MODE)
	@$(MAKE) dbt-build-local DATA_MODE=$(DATA_MODE)
	@$(MAKE) export-gold DATA_MODE=$(DATA_MODE)
	@$(TRANSFORM) query-summary --mode $(DATA_MODE)

test-unit: ## Executa testes unitários (sem dependência Docker)
	@$(PYTEST) -m unit -v

test-quality: ## Executa testes de qualidade de dados
	@$(PYTEST) -m data_quality -v

test-integration: ## Executa testes de integração (requer perfil core ativo)
	@$(PYTEST) -m integration -v

test: ## Executa toda a suíte pytest com relatório de cobertura
	@$(PYTEST) --cov=tupan --cov-report=term-missing -v

lint: ## Executa análise estática com Ruff
	@$(RUFF) check src tests

typecheck: ## Executa verificação estática de tipos com Mypy
	@$(MYPY) src

# --- Fase 4: Orquestração Apache Airflow ---
airflow-up: ## Constrói imagem e sobe Airflow (LocalExecutor) no profile orchestration
	$(COMPOSE_AIRFLOW) --profile core --profile orchestration up -d --build

airflow-down: ## Encerra os containers do Apache Airflow
	$(COMPOSE_AIRFLOW) --profile core --profile orchestration down

airflow-validate-dags: ## Verifica erros de importação das DAGs dentro do scheduler
	docker exec tupan-airflow-scheduler airflow dags list-import-errors
	docker exec tupan-airflow-scheduler airflow dags list

airflow-trigger-e2e: ## Despausa e dispara execução manual da DAG tupan_medallion_e2e
	docker exec tupan-airflow-scheduler airflow dags unpause tupan_medallion_e2e
	docker exec tupan-airflow-scheduler airflow dags trigger tupan_medallion_e2e --conf '{"data_mode": "$(DATA_MODE)", "enable_databricks_sync": false}'
