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

.PHONY: logfire-smoke
LOGFIRE_SEND_TO_LOGFIRE ?= false

define logfire_smoke_code
import logfire

client = logfire.configure(
    service_name="mcp-harness",
    environment="development",
    inspect_arguments=False,
)
with client.span("mcp-harness.logfire-smoke"):
    client.info("Logfire smoke test")
if not client.force_flush():
    raise SystemExit("Logfire did not flush before the timeout.")
endef
export logfire_smoke_code

logfire-smoke:
	LOGFIRE_SEND_TO_LOGFIRE="$(LOGFIRE_SEND_TO_LOGFIRE)" uv run --locked python -c "$$logfire_smoke_code"
