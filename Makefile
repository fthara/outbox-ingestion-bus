.PHONY: install test-offline lint up down

install:
	uv pip install -e ".[dev]"

test-offline:
	pytest -v --asyncio-mode=auto

lint:
	ruff check src tests

up:
	docker compose up -d

down:
	docker compose down -v