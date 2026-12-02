---
name: test-audit
description: "Writing/changing/reviewing/sweeping pytest tests: reject duplicate or implementation-coupled proof; remove test-only production seams."
---

# Test Audit

- Authoring gates every new/changed test.
- Audits: remove low-value proof in coherent owner batches; never chase deletion counts.
- Whole-subsystem campaign: read [CAMPAIGN.md](CAMPAIGN.md) first.

## Authoring gate

Before adding test, answer:

1. Protected observable behavior, invariant, or independent contract?
2. Credible regression that makes it fail?
3. Why existing proof misses it? Each contract: one primary owner at strongest
   boundary. Another layer needs distinct transport/lifecycle risk. Extend
   parametrize tables/shared fixtures; consolidate repeated setup.
4. Export, constant, parameter, injection hook with no production caller needed?
   Move proof to real boundary instead.

- Use the [boundary and cost guide](references/audit.md#boundaries-and-cost).
- Regressions must fail pre-fix for intended reason, pass after repair; report
  unavailable baseline proof.
- One owner regression covers bug; never replay at every crossed layer.
- Behavior-preserving refactors should not break test.

## Junk patterns

- Reject self-comparisons, copied inventories, source greps,
  implementation/call-shape assertions, duplicate contracts, test-only seams,
  subject-generated expected values, mocks supplying asserted behavior.
- Fixtures must not fabricate owner results/order or claim state the owner
  never stores.
- Negative controls must fail at intended guard; names must match exercised behavior.
- Auditing candidates: use [full checklist](references/audit.md#junk-patterns).

## Retention bar

- Keep independent HTTP API/OpenAPI, MCP tool/event/skill, protocol, config and
  env default, telemetry (span/log names, levels, attributes), entry-point,
  architecture (`tach`, import boundaries), security, observable-ordering
  contracts. Static/slow ≠ disposable.
- Source inspection must survive identifier-only refactors and guard independent
  user-facing contract.
- Baseline failures may be bugs to repair, not tests to delete.

## Audit and validation

- Before audit edit: read [candidate evidence and workflow](references/audit.md#candidate-evidence);
  inspect full owners/callers/history; record remaining proof before deletion.
- Delete obsolete production seams with tests; never optimize for deletion counts.
- Follow the [proof policy](references/audit.md#validation-and-handoff): focused
  `uv run --locked pytest <paths>`, then `make check` (100% branch coverage);
  then review with the `code-review` skill.
- Report causes, retained contracts, proof/cost, production versus test LOC,
  follow-ups. Commit/push/merge only with task authority.
