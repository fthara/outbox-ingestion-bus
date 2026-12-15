.PHONY: install test-offline lint format up down

install:
	uv pip install -e ".[dev]"

test-offline:
	uv run pytest -v

lint:
	uv run ruff check src tests

format:
	uv run ruff check --fix src tests
	uv run ruff format src tests

up:
	docker compose up -d

down:
	docker compose down -v