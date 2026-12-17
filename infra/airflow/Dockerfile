FROM apache/airflow:2.10.4-python3.11

USER root
RUN apt-get update \
    && apt-get install -y --no-install-recommends git curl \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

USER airflow

WORKDIR /opt/airflow

COPY --chown=airflow:root pyproject.toml README.md ./
COPY --chown=airflow:root src ./src

# Instala o pacote TUPAN com databricks-sdk (preservando pyarrow==17.0.0)
RUN pip install --no-cache-dir -e ".[databricks]"

# Ambiente isolado para dbt-databricks (evita conflito de pyarrow<15)
RUN python -m venv /opt/airflow/.venv-databricks \
    && /opt/airflow/.venv-databricks/bin/pip install --no-cache-dir \
        "dbt-databricks==1.8.8" \
        "databricks-sdk==0.17.0"

