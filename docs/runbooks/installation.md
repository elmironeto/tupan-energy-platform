# Runbook de Instalação — Linux Limpo (Ubuntu/Debian 64-bit)

## 1. Pré-requisitos do Sistema
Instale Docker Engine, Docker Compose v2, Python 3.11 e ferramentas básicas:

```bash
sudo apt-get update
sudo apt-get install -y ca-certificates curl gnupg git make python3.11 python3.11-venv
```

Instale o Docker Engine e o plugin `docker-compose-plugin` seguindo o repositório oficial do Docker e adicione seu usuário ao grupo `docker`:

```bash
sudo usermod -aG docker "$USER"
newgrp docker
docker --version
docker compose version
```

## 2. Preparação do Repositório
```bash
cd tupan-energy-platform
./scripts/bootstrap.sh
```

## 3. Configuração de Segredos
Edite o arquivo `.env` gerado e substitua **todas** as ocorrências de `CHANGE_ME_*` por senhas fortes únicas (mínimo 16 caracteres, sem espaços).

## 4. Instalação do Ambiente Python
```bash
make install-dev
# Opcional: para habilitar o adaptador Databricks Free Edition (ADR-002)
# make install-databricks
```

## 5. Validação e Inicialização do Perfil CORE
```bash
make validate-compose
make up-core
make health
```

## 6. Validação da Suíte de Testes
```bash
make lint
make typecheck
make test-unit
make test-integration
```

## 7. Ativação Opcional do Databricks Free Edition (ADR-002)
1. No SQL Editor do workspace Databricks Free Edition, execute `sql/databricks/00_setup_unity_catalog.sql`.
2. Instale a dependência opcional com `make install-databricks`.
3. No `.env`, defina `DATABRICKS_ENABLED=true`, `DATABRICKS_HOST`, `DATABRICKS_TOKEN` e `DATABRICKS_HTTP_PATH`.

## 8. Operação de Backup e Restauração
```bash
# Criar backup
make backup

# Restaurar backup específico
make restore BACKUP_DIR=backups/YYYYMMDD_HHMMSS
```
