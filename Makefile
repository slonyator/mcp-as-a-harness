python_dirs := $(wildcard src tests tools)

.PHONY: check lint typecheck test
check: lint typecheck test

lint:
ifneq ($(python_dirs),)
	uv run --locked --all-extras ruff format --check src tests tools
	uv run --locked --all-extras ruff check src tests tools
	uv run --locked --all-extras bandit -c pyproject.toml -r src tools
	uv run --locked --all-extras pylint src tests tools
	uv run --locked --all-extras tach check
	uv run --locked --all-extras deptry src
else
	@echo "Skipping lint: src and tests are absent."
endif

typecheck:
ifneq ($(python_dirs),)
	uv run --locked --all-extras mypy
	uv run --locked --all-extras basedpyright
	uv run --locked --all-extras pyrefly check -c pyproject.toml src tests tools
	uv run --locked --all-extras ty check src tests tools
else
	@echo "Skipping typecheck: src and tests are absent."
endif

test:
ifneq ($(python_dirs),)
	uv run --locked --all-extras pytest --cov
else
	@echo "Skipping test: src and tests are absent."
endif

.PHONY: e2e
e2e:
	@branch="$$(git rev-parse --abbrev-ref HEAD)"; \
	run_id="$$(uv run --locked python -m tests.run_id "$$branch" "$$(git rev-parse --short HEAD)")" || exit $$?; \
	echo "e2e run $$run_id started $$(date -u +%FT%TZ)"; \
	status=0; \
	MCP_HARNESS_E2E=1 TELEMETRY_RUN_ID="$$run_id" OTEL_RESOURCE_ATTRIBUTES="test.run_id=$$run_id" \
	  uv run --locked --all-extras pytest tests/e2e --no-cov -p no:cacheprovider -o log_cli=true -o log_cli_level=INFO || status=$$?; \
	echo "e2e run $$run_id finished $$(date -u +%FT%TZ)"; \
	exit $$status

.PHONY: test-telemetry
TELEMETRY_TESTS ?= tests/integration

test-telemetry:
	@sha="$$(git rev-parse HEAD)"; branch="$$(git rev-parse --abbrev-ref HEAD)"; \
	run_id="$$(uv run --locked python -m tests.run_id "$$branch" "$$(git rev-parse --short HEAD)")"; \
	echo "telemetry run $$run_id started $$(date -u +%FT%TZ) on $$branch"; \
	status=0; \
	env -u LOGFIRE_TOKEN LOGFIRE_ENVIRONMENT=test MCP_HARNESS_SEND_TELEMETRY=1 TELEMETRY_RUN_ID="$$run_id" \
	  OTEL_RESOURCE_ATTRIBUTES="test.run_id=$$run_id,vcs.ref.head.revision=$$sha,vcs.ref.head.name=$$branch" \
	  uv run --locked --all-extras pytest $(TELEMETRY_TESTS) --no-cov --logfire \
	  --logfire-service-name mcp-harness-tests || status=$$?; \
	echo "telemetry run $$run_id finished $$(date -u +%FT%TZ)"; \
	exit $$status

.PHONY: rename
rename:
	@test -n "$(WHAT)" -a -n "$(TO)" || { echo "usage: make rename WHAT=<file.py[:Name]> TO=<new name>"; exit 2; }
	uv run --locked --all-extras python tools/rename.py "$(WHAT)" "$(TO)"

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
	LOGFIRE_SEND_TO_LOGFIRE="$(LOGFIRE_SEND_TO_LOGFIRE)" uv run --locked --all-extras python -c "$$logfire_smoke_code"
