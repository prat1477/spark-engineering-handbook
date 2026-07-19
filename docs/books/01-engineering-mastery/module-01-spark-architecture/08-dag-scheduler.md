---
title: "Lesson 8 — DAG scheduler"
description: What the DAG scheduler does and where it sits in execution.
status: draft
audience: beginner
tags: [module-1, execution, dag-scheduler]
owner: "@spark-handbook/maintainers"
created: 2026-07-17
updated: 2026-07-17
---

# Lesson 8 — DAG scheduler

## Overview

The [DAG scheduler](../../../90-reference/glossary.md#dag-scheduler):

- Receives the execution lineage.
- Detects shuffle boundaries.
- Creates [stages](../../../90-reference/glossary.md#stage).

[Catalyst](../../../90-reference/glossary.md#catalyst) performs query optimization
before this step.

## Key takeaways

- The DAG scheduler turns lineage into stages at shuffle boundaries.
- Catalyst optimization happens first.

## See also

- Next: [Task scheduler](09-task-scheduler.md)
- [Module 1 overview](index.md) · [Glossary](../../../90-reference/glossary.md)
