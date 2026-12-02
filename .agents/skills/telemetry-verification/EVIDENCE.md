# Evidence

Rules for any check whose result someone will trust: a verification on a real environment, a probe, a trace query. A check does not fail by crashing; it fails by passing. Cite a rule by its number.

1. **Red before green.** Before a pass counts, make the check fail once on purpose: a foreign id, the flag in the other state, a wrong expected value. Name the case it caught.
2. **A state change, never an exit code.** The proof that something happened is a new document, a changed field, a span, a log line with its timestamp. An exit code of 0 or a 200 alone proves that a command ran.
3. **Silence counts only when something is listening.** An empty result is evidence only when the same query, in the same window, returns rows for a case known to produce them.
4. **Absence needs an independent reader.** Prove that something did not happen through a path the change under test does not share: the store itself, the other service's log, a separate query.
5. **Too clean is a finding.** Every case identical, an exact zero, no partial failure in a system with retries: check the instrument before reporting the result.
6. **Read the setting back.** A flag, header or parameter is in effect when the behavior or a log line shows its value, not when it was sent or toggled.
7. **One run is one run.** Where caching, polling or timing is in play, repeat the check and say how many runs agree.

In the report, every claim carries how it was established: ran, read, or assumed.
