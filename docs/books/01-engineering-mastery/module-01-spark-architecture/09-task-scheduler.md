---
title: "Lesson 9 — Task scheduler"
description: How the task scheduler assigns work to executors.
status: draft
audience: beginner
tags: [module-1, execution, task-scheduler]
owner: "@spark-handbook/maintainers"
created: 2026-07-17
updated: 2026-07-17
---

# Lesson 9 — Task scheduler

## Overview

The [task scheduler](../../../90-reference/glossary.md#task-scheduler):

- Assigns [tasks](../../../90-reference/glossary.md#task) to
  [executors](../../../90-reference/glossary.md#executor).
- Handles data locality and retries.

Executors never pull work; the scheduler pushes it.

## Key takeaways

- The task scheduler pushes tasks to executors, managing locality and retries.
- Executors do not pull work.

## See also

- Next: [End-to-end execution](10-end-to-end-execution.md)
- [Module 1 overview](index.md) · [Glossary](../../../90-reference/glossary.md)
