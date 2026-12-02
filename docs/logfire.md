# Logfire setup

Logfire projects receive telemetry independently of GitHub. This repository pins
the Python SDK and includes a smoke target.

## Local smoke test

```sh
uv sync --locked --all-extras
make logfire-smoke
```

Expect a span named `mcp-harness.logfire-smoke` and a nested
`Logfire smoke test` message in the terminal. This step needs no Logfire account.

## Verify delivery to Logfire

1. From a fresh checkout, authenticate the bundled CLI in the EU region and
   connect to the existing `slonyator/mcp-harness` project.

   ```sh
   uv run --locked logfire-cli --region eu --org slonyator auth
   uv run --locked logfire-cli --region eu --org slonyator init use --name mcp-harness
   ```

   The CLI stores local credentials in the ignored `.logfire/` directory.
   Keep credentials out of tracked files and command output.

2. Send the synthetic trace.

   ```sh
   env -u LOGFIRE_TOKEN make logfire-smoke LOGFIRE_SEND_TO_LOGFIRE=true
   ```

3. Open **Live view** in the selected Logfire project. Filter by service
   `mcp-harness` and open the `mcp-harness.logfire-smoke` span. Verify the
   nested log appears. The dashboard confirms delivery.

## Verify a change from the tests

`make test-telemetry` runs the integration tests and sends each one to the
`slonyator/mcp-harness` project as a trace of its own, tagged with a run id, the
commit and the branch. It needs the credentials from the first section and
never runs in `make check`. `TELEMETRY_TESTS=<path>` narrows it. Query the
run's records as `.agents/skills/telemetry-verification/SKILL.md` says.

## Deployments

Each service entry point configures Logfire through `src/mcp_harness/telemetry.py`
before it adds framework instrumentation. For deployments, supply a project write
token as `LOGFIRE_TOKEN` through the deployment's secret store.

[Pydantic's first-trace guide](https://pydantic.dev/docs/logfire/get-started/first-trace/)
