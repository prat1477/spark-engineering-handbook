---
title: "Companion 9 — Task scheduler"
description: Interview-companion recall for how the task scheduler assigns work to executors.
status: draft
audience: advanced
tags: [module-1, interview, companion, task-scheduler]
owner: "@spark-handbook/maintainers"
created: 2026-07-22
updated: 2026-07-22
---

# Companion 9 — Task scheduler

**Canonical source:** [Mastery M1 L9 — Task scheduler](../../01-engineering-mastery/module-01-spark-architecture/09-task-scheduler.md).

## Definition

The [task scheduler](../../../90-reference/glossary.md#task-scheduler) assigns
individual [tasks](../../../90-reference/glossary.md#task) from a stage to
[executor](../../../90-reference/glossary.md#executor) cores, handling data
locality and retries.

## Why it exists

Once stages exist, someone must place each task on a slot, preferring nodes that
already hold the data — that is the task scheduler's job.

## Must remember

- It takes tasks from the DAG scheduler and places them on executor cores.
- It manages **data locality** and **retries** on failure.
- **Executors never pull work; the scheduler pushes it.**

## Interview traps

- "Executors pick up tasks from a queue." No — the scheduler pushes tasks to them.
- "Task scheduler creates stages." No — the DAG scheduler does; the task scheduler
  only places tasks.
- "Locality doesn't matter with fast networks." It still cuts shuffle-read and
  read-path cost at scale.

## Frequently asked questions

- **Q: What does the task scheduler optimize for?**
  **A:** Data locality (run the task where the data is) and resilience (retry
  failed tasks, tolerate stragglers).
- **Q: What happens when a task fails?**
  **A:** It is retried (up to `spark.task.maxFailures`); repeated failure fails
  the stage and job.

## Spark UI clues

- The **Stages** page shows each task's **Locality Level** (PROCESS_LOCAL,
  NODE_LOCAL, RACK_LOCAL, ANY) and retry counts.

## Performance notes

- Speculative execution (`spark.speculation`) relaunches stragglers; useful on
  heterogeneous clusters, wasteful if skew is the real cause.

## Staff engineer notes

- Locality is best-effort with a wait timeout (`spark.locality.wait`): the
  scheduler trades a short wait for a local slot against launching remotely now.

## 30-second revision

- Places tasks on executors; optimizes locality; retries failures.
- Push model — executors don't pull.

## Memory hooks

- **Task scheduler = "which core runs this task, and where's the data?"**
