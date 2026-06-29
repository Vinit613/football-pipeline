# football-pipeline — common commands.
# Most targets are thin wrappers over docker compose so a fresh clone needs
# only Docker installed.

COMPOSE = docker compose

.PHONY: help build up down logs ps pipeline ingest transform curate test notebook clean

help:
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | \
		awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-12s\033[0m %s\n", $$1, $$2}'

build: ## Build the Airflow/Spark image
	$(COMPOSE) build

up: ## Start MinIO, Postgres, and Airflow
	$(COMPOSE) up -d
	@echo "MinIO console: http://localhost:9001 (minioadmin/minioadmin)"
	@echo "Airflow UI:    http://localhost:8080 (airflow/airflow)"

down: ## Stop all services (keep volumes)
	$(COMPOSE) down

clean: ## Stop and remove volumes (wipes data + warehouse)
	$(COMPOSE) down -v

ps: ## Show service status
	$(COMPOSE) ps

logs: ## Tail Airflow scheduler logs
	$(COMPOSE) logs -f airflow-scheduler

# ---- Pipeline (standalone, no Airflow needed) ----------------------------
pipeline: ## Run full pipeline ingest->transform->curate for COMPETITIONS in .env
	$(COMPOSE) run --rm airflow-cli python pipeline.py --all

ingest: ## Run ingestion only
	$(COMPOSE) run --rm airflow-cli python pipeline.py --stage ingest

transform: ## Run transform only
	$(COMPOSE) run --rm airflow-cli python pipeline.py --stage transform

curate: ## Run curate only
	$(COMPOSE) run --rm airflow-cli python pipeline.py --stage curate

test: ## Run the test suite inside the container
	$(COMPOSE) run --rm airflow-cli pytest

notebook: ## Launch JupyterLab against the curated tables (http://localhost:8888)
	$(COMPOSE) run --rm --service-ports airflow-cli \
		jupyter lab --ip=0.0.0.0 --port=8888 --no-browser --allow-root \
		--NotebookApp.token='' --notebook-dir=/opt/airflow/project/notebooks
