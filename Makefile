python_dirs := $(wildcard src tests)

.PHONY: check lint typecheck test
check: lint typecheck test

lint:
ifneq ($(python_dirs),)
	uv run --locked ruff format --check src tests
	uv run --locked ruff check src tests
	uv run --locked bandit -c pyproject.toml -r src
	uv run --locked pylint src tests
	uv run --locked tach check
	uv run --locked deptry src
else
	@echo "Skipping lint: src and tests are absent."
endif

typecheck:
ifneq ($(python_dirs),)
	uv run --locked mypy
	uv run --locked basedpyright
	uv run --locked pyrefly check -c pyproject.toml src tests
	uv run --locked ty check src tests
else
	@echo "Skipping typecheck: src and tests are absent."
endif

test:
ifneq ($(python_dirs),)
	uv run --locked pytest --cov
else
	@echo "Skipping test: src and tests are absent."
endif
