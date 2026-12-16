# xzdemo — all development shortcuts, for every service, in one place
# Requires: uv (cdc/producer/airflow), docker, gcloud

# gcloud CLI and ADC credentials of this repo only (scripts/gcloud-setup.sh), never ~/.config/gcloud
export CLOUDSDK_CONFIG := $(CURDIR)/.config/gcloud

PROJECT_ID := xz12321
REGION     := asia-southeast2

PY_DIRS := cdc producer airflow

.PHONY: help \
	install gcloud-setup \
	dd up down build logs psql

help: ## Show this help message
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) \
		| awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-20s\033[0m %s\n", $$1, $$2}'

## --- setup / install ---

install: ## Install dependencies for every service
	@for d in $(PY_DIRS); do echo "==> install $$d"; (cd $$d && uv sync) || exit 1; done

gcloud-setup: ## Authenticate repo-scoped GCP ADC credentials
	./scripts/gcloud-setup.sh $(PROJECT_ID)

## --- docker compose ---

dd: ## Start all Docker services
	docker compose up --build

psql: ## Open psql shell in the Postgres container
	docker compose exec postgres psql -U postgres
