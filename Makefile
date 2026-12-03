# Shortcuts (Linux / macOS / Git Bash). Windows PowerShell users: run the commands shown in README.md.
DATA ?= data/raw/flights_clean.csv

.PHONY: help setup up down reset logs ps lint test prepare split demo-files feed train-dag train-local

help:
	@echo "make setup       copy .env.example to .env"
	@echo "make up          build and start every container"
	@echo "make down        stop the containers (data is kept)"
	@echo "make reset       stop and DELETE all volumes (database, MLflow, Grafana)"
	@echo "make lint / test run flake8 / pytest like the CI"
	@echo "make prepare     data/raw/flights.csv -> $(DATA)"
	@echo "make split       inject errors in $(DATA) and split it into 50 files in data/raw_data"
	@echo "make demo-files  create the 5 defense demo files in data/demo_files"
	@echo "make feed        drop one new file in data/raw_data every minute"
	@echo "make train-dag   trigger the training DAG now"

setup:
	python scripts/setup_env.py

up:
	docker compose up --build -d

down:
	docker compose down

reset:
	docker compose down -v

logs:
	docker compose logs -f

ps:
	docker compose ps

lint:
	ruff check .
	ruff format --check .
	flake8 .

test:
	pytest -q

prepare:
	python scripts/prepare_dataset.py data/raw/flights.csv $(DATA) --sample 200000

split:
	python scripts/inject_errors.py $(DATA) data/raw/flights_with_errors.csv --all 0.02 --seed 1
	python scripts/split_dataset.py data/raw/flights_with_errors.csv data/raw_data 50

demo-files:
	python scripts/make_demo_files.py $(DATA) data/demo_files

feed:
	python scripts/generate_ingestion_files.py $(DATA) --interval 60 --error_rate 0.4

train-dag:
	docker compose exec airflow-scheduler airflow dags trigger training_dag

train-local:
	python scripts/preprocess_and_train.py data/training/base_train.csv models/model.pkl
