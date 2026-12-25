---
name: conversation-processing
description: Summarize in one sentence what came out of a conversation and extract exactly three keywords. Use it for an exchange between two or more speakers, such as a chat log, an email thread, an interview or a meeting transcript.
---

# Conversation processing

Given the text of a conversation, produce:

- `summary`: a single sentence that says what the speakers agreed, decided or left open, not who said what.
- `keywords`: exactly three non-empty keywords that name the subjects discussed, not the speakers.

Do not add anything else to the result.

## The tools beside this skill

A client starts the work with `analyze_text`; `translate_text` starts a translation, which other
skills cover. The program that runs you hands your result back with
`submit_result`, or the reason for a failure with `report_failure`. A worker can claim a waiting task with
`claim_work`, so that no other worker takes it. You call none of them; you only return the
result.
