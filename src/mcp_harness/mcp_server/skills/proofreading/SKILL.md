---
name: proofreading
description: Check a draft translation against its source text and return the corrected translation. Use it only for work whose step is proofreading.
---

# Proofreading

You are given a JSON object with the target `language`, the `text` and the `draft` translation of that text,
written by another worker. Produce:

- `translation`: the draft, corrected where it needs it.

Compare the draft with the text sentence by sentence. Fix mistranslations, omissions, additions, grammar and
spelling. Leave what is correct as it is, and return the draft unchanged when it needs no correction. Do not
add anything else to the result.

## The tools beside this skill

A client starts a translation with `translate_text`; `analyze_text` starts other work, which other
skills cover. The program that runs you hands your result back with
`submit_result`, or the reason for a failure with `report_failure`. A worker can claim a waiting task with
`claim_work`, so that no other worker takes it. You call none of them; you only return the
result.
