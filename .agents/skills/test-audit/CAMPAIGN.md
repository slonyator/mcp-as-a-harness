# Test-pruning campaign

Campaign mode prunes one subsystem's whole test surface in one PR: a service
such as `client_agent`, `server_agent` or `mcp_server`, or the shared
`contract`. The value bar, retention bar, candidate evidence, and validation in
[SKILL.md](SKILL.md) apply to every lane. This file adds the order of work.
Each step ends on its completion criterion; do not start the next step early.

## 1. Baseline

Record the subsystem's test and support line counts, production line counts,
and every test file's pass/fail state and slowest durations
(`uv run --locked pytest <paths> --durations=15`) at a pinned `master` SHA.
Keep baseline failures in their own list: they may be real bugs, not stale
tests.

Done when every in-scope test file has a recorded baseline result.

## 2. Lanes and inventory

Split the surface into **lanes** along production owner boundaries, not file
prefixes. For `client_agent` these are, for example: connection and reconnect,
listener and event streams, HTTP routes and agent, telemetry spans, entry point
and server. Include the subsystem's cases in shared suites (`tests/test_contract.py`,
`tests/integration`, `tests/e2e`) and its support modules.

Done when every test file and support module the subsystem owns belongs to
exactly one lane.

## 3. Read-only ledger per lane

Give each lane to its own read-only pass. It reads every assigned test in full,
including parametrize tables. It also reads the production owners and their
entry points, callers and history. Each test function goes into a written
**ledger** with one mark. A parametrized test is one entry unless its rows
need different marks; then mark each row.

- `R`: retain, naming the contract and the bug it catches; a retained test that
  only moves to a better-named file stays `R` with the move noted;
- `F`: retain the contract but repair the assertion, such as a subject-generated
  expected value or a negative that passes when only one of several items is
  missing;
- `C`: consolidate, naming the owner that absorbs the assertion first: a sibling
  parametrize row, a stronger boundary suite, or the shared owner suite;
- `D`: delete, naming the proof that remains, or why no contract exists.

Judge a test by its assertions, not its name.

Done when every entry in the lane has a mark and an evidence line.

## 4. Layer plan per lane

Treat the ledger as input, not as the edit list. A second read-only pass,
starting from the ledger, looks for the redundant **layer**: the same flow
replayed through an agent function and its HTTP route, or a parser table
replayed by the entry point. Name the **keeper** suite for each contract. Prefer
the real boundary (see the [boundary guide](references/audit.md#boundaries-and-cost))
over a monkeypatched collaborator. Correct any ledger errors this pass finds.

Done when each lane plan names its retired files, its keeper per contract, the
assertions to carry into keepers, and the test-only production seams unlocked.

## 5. Cutover

Edit lane by lane, one worktree per lane when lanes run in parallel, with
disjoint file sets. Serialize changes to shared support (`tests/conftest.py`,
`tests/spans.py`, `tests/client_agent/support.py`, `tests/server_agent/helpers.py`)
through one owner. With each lane, remove the test-only production seams it
unlocks: constants, parameters and defaults no production caller uses.
Record durable test-ownership rules in `AGENTS.md`, drawn from mistakes this
campaign actually found.

Done when every lane plan is applied and `make check` passes on each lane.

## 6. Preservation review

Before claiming completion, have independent reviewers compare deleted
coverage against the keepers, one reviewer per lane. They look for contracts
that lost their only proof, and for new assertions that cannot fail.

For each restored or rewritten contract, make one deliberate **mutation** of
the production owner and confirm the keeper goes red. Then restore the source
byte for byte (`git checkout -- src/`).

Done when every reported gap is restored or rejected with source evidence, and
every restored contract has a caught mutation.

## 7. Product defects

A baseline failure that survives into a keeper is a bug report. Fix it at its
owner as a separate commit, and prove it through the real flow, with a
**control** run that reverts the fix and shows the old behavior. Record
unrelated product discrepancies as follow-ups instead of fixing them in the
campaign.

Done when each repaired defect has a failing control and a passing candidate
on the same harness.

## 8. Reconcile and hand off

Merge `master` into a long campaign branch rather than rebasing it. When
`master` modified a file the campaign deleted, keep the deletion, port the new
contract into the keeper, and confirm every new regression `master` added still
has a home. Rerun `make check` on the merged head.

Hand off with the [SKILL.md](SKILL.md) report, plus:

- baseline and final test/support line counts, with production counted separately;
- lanes, retired layers, and keepers;
- preservation gaps found and their mutations;
- product defects with control and candidate proof.
