# gcloud CLI and ADC credentials of this repo only (scripts/gcloud-setup.sh), never ~/.config/gcloud
export CLOUDSDK_CONFIG := $(CURDIR)/.config/gcloud

PROJECT_ID := xz12321
REGION := asia-southeast2

.PHONY: gcloud-setup up down logs build

gcloud-setup:
	./scripts/gcloud-setup.sh $(PROJECT_ID)

build:
	docker compose build

up:
	docker compose up --build

down:
	docker compose down

logs:
	docker compose logs -f
