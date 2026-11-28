# MCP Harness agent instructions

## Development

- Use Python 3.14 and uv. Run `uv sync --locked --all-extras` to install dependencies from
  `uv.lock`.
- Run `make check` for linting, all four type checkers, and pytest with the
  100% branch coverage requirement. The current targets skip while both
  `src/` and `tests/` are absent.
- Never use `--no-verify`.
- Preserve the strict checker settings when adding application code.

## Pydantic Logfire

Logfire projects receive telemetry independently of GitHub. This repository
pins the Python SDK and includes a smoke target while the application is empty.

### Local smoke test

```sh
uv sync --locked --all-extras
make logfire-smoke
```

Expect a span named `mcp-harness.logfire-smoke` and a nested
`Logfire smoke test` message in the terminal. This step needs no Logfire account.

### Verify delivery to Logfire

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

When the application has an entry point, call `logfire.configure()` there
before adding framework instrumentation. For deployments, supply a project
write token as `LOGFIRE_TOKEN` through the deployment’s secret store.

[Pydantic’s first-trace guide](https://pydantic.dev/docs/logfire/get-started/first-trace/)
