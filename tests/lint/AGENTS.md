# Lint test standards

Repo-wide structural gates written as tests: they scan the source tree
and fail on a rule violation instead of testing behavior. They run with
the rest of the suite in `make check`.

## What lives here

One `test_<rule>.py` per gate; the list of gates is the list of those
files. Shared helpers live in `tests/lint/conftest.py`.

## Writing a gate

- Reuse the shared helpers of `tests/lint/conftest.py`. Every gate that
  walks a tree lists its files through them.
- The trees a gate scans are one module-level constant, so widening the
  scan is a one-line change.
- Test each gate on small fake sources as well as the real tree, so a
  gate that stops finding violations fails its own test.
- A violation is fixed in the code, never silenced with a comment or
  left in place.
- A rule that truly needs an exception lists it in the gate's own
  allowlist with a reason, naming the file and a piece of its text,
  never a line number.
