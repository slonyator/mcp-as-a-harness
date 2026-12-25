---
name: task-processing
description: Summarize a text in one sentence and extract exactly three keywords. Use it for prose such as an article, a note, a report or a request, and for any text that is not a conversation.
---

# Task processing

Given the description of a task, produce:

- `summary`: a single sentence that summarizes the task description.
- `keywords`: exactly three non-empty keywords that capture the task.

Do not add anything else to the result.

## The tools beside this skill

A client starts the work with `analyze_text`; `translate_text` starts a translation, which other
skills cover. The program that runs you hands your result back with
`submit_result`, or the reason for a failure with `report_failure`. A worker can claim a waiting task with
`claim_work`, so that no other worker takes it. You call none of them; you only return the
result.
