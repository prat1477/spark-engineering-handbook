---
title: "Companion 8 — DAG scheduler"
description: Interview-companion recall for what the DAG scheduler does.
status: draft
audience: advanced
tags: [module-1, interview, companion, dag-scheduler]
owner: "@spark-handbook/maintainers"
created: 2026-07-22
updated: 2026-07-22
---

# Companion 8 — DAG scheduler

**Canonical source:** [Mastery M1 L8 — DAG scheduler](../../01-engineering-mastery/module-01-spark-architecture/08-dag-scheduler.md).

## Definition

The [DAG scheduler](../../../90-reference/glossary.md#dag-scheduler) turns a job's
lineage into a graph of [stages](../../../90-reference/glossary.md#stage) by
detecting shuffle boundaries.

## Why it exists

Someone must decide *where stages break* and *what can pipeline*; the DAG
scheduler is the stage-level planner between the optimized plan and the task
scheduler.

## Must remember

- Input: execution lineage (post-Catalyst). Output: a DAG of stages.
- It splits stages at **wide dependencies** (shuffles).
- It runs on the driver, before the task scheduler.

## Interview traps

- "The DAG scheduler assigns tasks to executors." No — that is the *task*
  scheduler; the DAG scheduler only builds stages.
- "It optimizes the query." No — [Catalyst](../../../90-reference/glossary.md#catalyst)
  optimizes first; the DAG scheduler works on the result.

## Frequently asked questions

- **Q: DAG scheduler vs. task scheduler?**
  **A:** DAG scheduler builds *stages* from lineage; task scheduler places
  *tasks* from those stages onto executors.
- **Q: How does it decide stage boundaries?**
  **A:** At wide dependencies, where a shuffle is required.

## Spark UI clues

- The **DAG Visualization** on a job/stage page shows exactly where the scheduler
  cut stages — one box per stage, edges are shuffles.

## Staff engineer notes

- It also handles stage-level fault tolerance: if a shuffle output is lost, it
  resubmits the missing parent stage rather than the whole job.

## 30-second revision

- Lineage in, stages out; cuts at shuffle boundaries.
- Runs after Catalyst, before the task scheduler.

## Memory hooks

- **DAG scheduler = "where do stages break?"**
