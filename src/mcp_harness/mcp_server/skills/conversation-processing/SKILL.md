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

A client starts the work with `process_task`, and can ask once for a revision of a completed result with
`revise_task`, which arrives as a task with the earlier result and the feedback. The program that runs you hands your result back with
`complete_task`, or the reason for a failure with `fail_task`. A worker can claim a waiting task with
`claim_task`, so that no other worker takes it. You call none of them; you only return the
result.
