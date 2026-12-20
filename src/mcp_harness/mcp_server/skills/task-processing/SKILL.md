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

A client starts the work with `process_task`, and can ask once for a revision of a completed result with
`revise_task`, which arrives as a task with the earlier result and the feedback. The program that runs you hands your result back with
`complete_task`, or the reason for a failure with `fail_task`. A worker can claim a waiting task with
`claim_task`, so that no other worker takes it. You call none of them; you only return the
result.
