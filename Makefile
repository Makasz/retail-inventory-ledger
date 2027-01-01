.PHONY: demo bench test check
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
