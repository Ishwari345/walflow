.PHONY: install lint type test unit integration chaos cov infra infra-stop bench up down demo

install:        ## editable install with dev tools
	pip install -e ".[dev]"
lint:
	ruff check src tests benchmarks examples && ruff format --check src tests
type:
	mypy src
unit:
	pytest tests/unit -q
integration:    ## needs Postgres (wal_level=logical) + Redis; see infra
	pytest tests/integration -q
chaos:
	pytest tests/chaos -q -s
test:
	pytest -q
cov:
	pytest -q --cov=walflow --cov-report=term-missing:skip-covered
infra:          ## throwaway Postgres :5433 + Redis :6380 without Docker
	scripts/local-infra.sh start
infra-stop:
	scripts/local-infra.sh stop
bench:
	python benchmarks/bench.py catchup --events 100000 --sink null
	python benchmarks/bench.py latency --rate 200 --seconds 15
up:
	docker compose -f deploy/compose.yml up --build -d
down:
	docker compose -f deploy/compose.yml down -v
demo:
	docker compose -f deploy/compose.yml --profile demo up --build
