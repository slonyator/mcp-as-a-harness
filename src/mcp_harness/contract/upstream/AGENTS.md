# contract/upstream

Typed entry points to third-party APIs whose own signatures carry types the
strict checkers cannot resolve. The repo keeps no hand-written type stubs.

## Rules

- **Only this package imports a third-party name whose signature carries an
  unknown type.** Everything else imports the typed entry point from here.
- **basedpyright allows unknown types in this package only.** `pyproject.toml`
  scopes the relaxation to this directory; every other checker stays strict
  here too.
- **An entry point only forwards.** It takes fully typed arguments, passes them
  on unchanged and returns the library's own result, so no logic hides where a
  checker is relaxed.
