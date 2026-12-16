---
name: telemetry-verification
description: "Verify a change in Logfire after green tests: run the integration tier with telemetry, query its traces by run id and test, check the change's spans, logs, levels and timing, and read the trace for simplifications."
---

# Telemetry verification

Green tests show the assertions held. The trace shows what the system did:
which spans and logs the change produced, their levels and parentage, what
else ran, and how long it took. Verify there, and keep the queries and results
as the evidence of the task.

Project: EU `slonyator/mcp-harness`, queried through the Logfire MCP
`query_run` tool with `project: slonyator/mcp-harness`. Every rule of
[EVIDENCE.md](EVIDENCE.md) applies to a result you report.

## Setup

The run needs local credentials for the project. From a fresh checkout,
authenticate the bundled CLI in the EU region and select the project:

```sh
uv run --locked logfire-cli --region eu --org slonyator auth
uv run --locked logfire-cli --region eu --org slonyator init use --name mcp-harness
```

The CLI stores the credentials in the ignored `.logfire/` directory. Keep them
out of tracked files and command output.

`make logfire-smoke` checks the SDK without an account: it prints a span named
`mcp-harness.logfire-smoke` with a nested `Logfire smoke test` message. To check
delivery, send that trace and find it in the project's **Live view** under
service `mcp-harness`:

```sh
env -u LOGFIRE_TOKEN make logfire-smoke LOGFIRE_SEND_TO_LOGFIRE=true
```

## 1. Launch

```sh
make test-telemetry
make test-telemetry TELEMETRY_TESTS=tests/integration/test_task_flow.py
```

The target prints `telemetry run <id> started <UTC>`, then
`telemetry run <id> sent <N> traces, <M> records` and `... finished <UTC>`.
N and M are what the run exported, counted in the process; a run is not one
trace per test, so the test count is no target.
The run id is `<UTC yyyymmddThhmmssZ>-<branch slug>-<short sha>-<8 hex>`, unique
per run even for parallel worktrees on one commit; the full sha and the branch
ride on every record. It runs the integration tier by default; each test is one
trace rooted at the test span, and every span and log it causes is nested under
it. A failed flush fails the target. It needs the ignored `.logfire/`
credentials of Setup. Only the integration tier is supported; a
run of the whole suite did not finish in five minutes and is not investigated.

Done when you hold the run id, N and M, and a UTC window padded a minute
either side.

## 2. Doctor

An empty answer proves nothing until the run is there. Pass `start_timestamp`
and `end_timestamp` of the window, then count:

```sql
SELECT count(*) AS records, count(DISTINCT trace_id) AS traces
FROM records
WHERE otel_resource_attributes->>'test.run_id' = '<run id>'
```

Ingestion lags the run by one to twenty minutes. Re-query until `traces`
equals N; a lower count is ingestion lag, not a result, and compares nothing.
Only then use the other queries. Records of a run share the
resource attributes `test.run_id`, `vcs.ref.head.revision` and
`vcs.ref.head.name`; `deployment.environment.name` is `test`.

Done when `traces` equals N.

## 3. Drive

Replace `<run id>` in every query. Select a test by its node id.

**One test's span tree** (parentage, order, level, milliseconds):

```sql
WITH t AS (
  SELECT trace_id FROM records
  WHERE otel_resource_attributes->>'test.run_id' = '<run id>'
    AND parent_span_id IS NULL AND span_name = '<tests/...::test_name>')
SELECT r.start_timestamp, r.span_id, r.parent_span_id, r.kind, r.level,
       r.span_name, round(r.duration * 1000, 1) AS ms
FROM records r JOIN t ON r.trace_id = t.trace_id
WHERE r.otel_resource_attributes->>'test.run_id' = '<run id>'
  AND r.kind <> 'pending_span'
ORDER BY r.start_timestamp LIMIT 200
```

**Every span and log name of the run** with level and count:

```sql
SELECT regexp_replace(span_name, '^tests/.*', 'tests/<test>') AS name,
       level, kind, count(*) AS n
FROM records
WHERE otel_resource_attributes->>'test.run_id' = '<run id>'
  AND kind <> 'pending_span' AND span_name <> 'pytest: {project}'
GROUP BY 1, 2, 3 ORDER BY n DESC LIMIT 100
```

**Error records per test.** A record belongs to the test whose root span shares
its trace id:

```sql
WITH t AS (
  SELECT trace_id, span_name AS test FROM records
  WHERE otel_resource_attributes->>'test.run_id' = '<run id>'
    AND parent_span_id IS NULL AND span_name LIKE 'tests/%')
SELECT coalesce(t.test, '<no test span>') AS test, r.span_name, r.level,
       r.exception_type, r.exception_message,
       r.http_response_status_code AS http, count(*) AS n
FROM records r LEFT JOIN t ON r.trace_id = t.trace_id
WHERE r.otel_resource_attributes->>'test.run_id' = '<run id>'
  AND (r.level >= 17 OR r.otel_status_code = 'ERROR')
GROUP BY 1, 2, 3, 4, 5, 6 ORDER BY test, n DESC LIMIT 100
```

Warnings are `level = 13`; swap the filter to see them.

**Records outside any test trace** (a hop that dropped the trace context):

```sql
WITH t AS (
  SELECT DISTINCT trace_id FROM records
  WHERE otel_resource_attributes->>'test.run_id' = '<run id>'
    AND parent_span_id IS NULL AND span_name LIKE 'tests/%')
SELECT r.span_name, r.kind, r.level, count(*) AS n
FROM records r LEFT JOIN t ON r.trace_id = t.trace_id
WHERE r.otel_resource_attributes->>'test.run_id' = '<run id>'
  AND t.trace_id IS NULL AND r.span_name <> 'pytest: {project}'
GROUP BY 1, 2, 3 ORDER BY n DESC LIMIT 50
```

**Slowest tests:**

```sql
SELECT span_name AS test, round(duration, 3) AS seconds,
       attributes->>'test.outcome' AS outcome
FROM records
WHERE otel_resource_attributes->>'test.run_id' = '<run id>'
  AND parent_span_id IS NULL AND span_name LIKE 'tests/%'
ORDER BY duration DESC LIMIT 10
```

**Diff of two runs** by name and level; only rows whose count changed:

```sql
WITH r AS (
  SELECT otel_resource_attributes->>'test.run_id' AS run_id,
         regexp_replace(span_name, '^tests/.*', 'tests/<test>') AS name,
         level, count(*) AS n
  FROM records
  WHERE otel_resource_attributes->>'test.run_id' IN ('<before>', '<after>')
    AND kind <> 'pending_span'
  GROUP BY 1, 2, 3)
SELECT coalesce(a.name, b.name) AS name, coalesce(a.level, b.level) AS level,
       a.n AS before_n, b.n AS after_n
FROM (SELECT * FROM r WHERE run_id = '<before>') a
FULL OUTER JOIN (SELECT * FROM r WHERE run_id = '<after>') b
  ON a.name = b.name AND a.level = b.level
WHERE a.n IS DISTINCT FROM b.n ORDER BY name LIMIT 100
```

Verify the change: its spans and logs by exact name, level, attributes and
parent, in the expected order, with no duplicate span, no unexpected warning or
error, and no retry. A green integration run has zero error records except in
tests that exist to prove an outage or a failing request; name each such test
and its expected records, and treat any other error record as a finding.

Then read the tree for simplification: spans no one needs, repeated calls or
round trips (for example `tools/list` before every tool call, `server/discover`
per connection), noisy or duplicate logs, slow steps, waits longer than the
behavior needs. A candidate is a query plus its result.

Done when every criterion points at a query and its rows.

## 4. Evidence

Save each query and its result under
`.workspace/verification/<yyyymmdd-hhmm>-<slug>/` (ignored by git): the run id
and window, the doctor count, one `.sql` file per query and the result beside
it. A task report cites those files.

## 5. Cleanup

Nothing keeps running. Records stay in Logfire; the run id selects them.

## Traps

- `otel_resource_attributes` holds the run id; `attributes` does not.
- Read an attribute with `attributes->>'dotted.key'`; `level` 17 and up is an
  error, `otel_status_code = 'ERROR'` can be set without an exception.
- FastAPI records a client disconnect during a stream as an error span
  (`error.type = ConnectionError`) on a 200 response. A test that ends its
  stream by disconnecting shows it; end the last stream the way the server's
  shutdown does (`tests/support/asgi.py`).
- A request over a real loopback socket carries no trace context into the
  server it reaches; its spans appear outside the test trace.
- Every record is also in memory: a trace shows what the in-memory capture
  holds plus whatever its test filtered out; compare both before blaming code.
- A run sends real telemetry: it needs network and never runs in `make check`.
