.PHONY: demo bench test check warehouse-up warehouse-check warehouse-down
COMPOSE := docker compose -f warehouse/compose.yaml
export PYTHONPATH := src

demo:  ## Simulate a messy month of store events and audit the result
	python3 -m retail_ledger demo

bench: ## Incremental update versus full rebuild
	python3 -m retail_ledger bench

test:
	python3 -m pytest -q

check: test
	ruff check .
	ruff format --check .
	mypy

warehouse-up: ## Start PostgreSQL, Debezium, Redpanda and ClickHouse
	$(COMPOSE) up -d --wait

warehouse-check: ## Send the same messages through both versions and compare every row
	python3 warehouse/check.py

warehouse-down: ## Stop the containers and delete their data
	$(COMPOSE) down -v
