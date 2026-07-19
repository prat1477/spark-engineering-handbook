---
title: "Lesson 7 — Jobs, stages, and tasks"
description: How an action becomes jobs, stages, and tasks.
status: draft
audience: beginner
tags: [module-1, execution, jobs, stages, tasks]
owner: "@spark-handbook/maintainers"
created: 2026-07-17
updated: 2026-07-17
---

# Lesson 7 — Jobs, stages, and tasks

## Overview

An action expands into a hierarchy of work:

```text
Action → Job → Stages → Tasks
```

- One [action](../../../90-reference/glossary.md#action) creates one
  [job](../../../90-reference/glossary.md#job).
- A job is split into [stages](../../../90-reference/glossary.md#stage) at shuffle
  boundaries.
- Each stage runs as a set of [tasks](../../../90-reference/glossary.md#task).

One task processes one [partition](../../../90-reference/glossary.md#partition).

## Key takeaways

- Action → job → stage → task.
- One task processes one partition.

## See also

- Next: [DAG scheduler](08-dag-scheduler.md)
- [Module 1 overview](index.md) · [Glossary](../../../90-reference/glossary.md)
