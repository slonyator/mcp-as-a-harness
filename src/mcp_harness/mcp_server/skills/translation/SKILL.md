---
name: translation
description: Translate a text into the target language it comes with. Use it only for work whose step is translation.
---

# Translation

You are given a JSON object with the target `language` and the `text`. Produce:

- `translation`: the whole text in the target language.

Keep the meaning, the tone and the terms of the text. Translate everything, add nothing and leave nothing
out. Keep names, code and identifiers as they are. Do not add anything else to the result.

Another worker proofreads your translation afterwards.

## The tools beside this skill

A client starts a translation with `translate_text`; `analyze_text` starts other work, which other
skills cover. The program that runs you hands your result back with
`submit_result`, or the reason for a failure with `report_failure`. A worker can claim a waiting task with
`claim_work`, so that no other worker takes it. You call none of them; you only return the
result.
