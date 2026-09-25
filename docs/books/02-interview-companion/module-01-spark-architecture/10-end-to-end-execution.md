---
title: "Companion 10 — End-to-end execution"
description: Interview-companion recall for the full path from code to results.
status: draft
audience: advanced
tags: [module-1, interview, companion, end-to-end]
owner: "@spark-handbook/maintainers"
created: 2026-07-22
updated: 2026-07-22
---

# Companion 10 — End-to-end execution

**Canonical source:** [Mastery M1 L10 — End-to-end execution](../../01-engineering-mastery/module-01-spark-architecture/10-end-to-end-execution.md).

## Definition

The full path a query takes from user code to results, through Catalyst, the
schedulers, and the executors.

## Why it exists

It ties every other concept together; "walk me through what happens when I call an
action" is one of the most common senior interview questions.

## Must remember

- The path (memorize it):

```text
Code → SparkSession → Catalyst → logical plan → optimized plan
  → physical plan → SparkContext → DAG scheduler → task scheduler
  → executors → results
```

- Deeper version: [Evolution of Spark APIs](../module-02-apis-and-execution-internals/01-evolution-of-spark-apis.md).

## Interview traps

- "It runs top to bottom as I type." Nothing runs until an action; then the whole
  optimized plan executes.
- "Catalyst runs on executors." Catalyst runs on the **driver**; executors run
  tasks.

## Frequently asked questions

- **Q: Walk me through executing an action.**
  **A:** Session receives the plan → Catalyst optimizes to a physical plan →
  SparkContext hands it to the DAG scheduler (stages) → task scheduler (tasks) →
  executors run tasks on partitions → results return.
- **Q: Where is the boundary between planning and running?**
  **A:** Physical plan → RDD of rows: planning is on the driver, running is on
  executors.

## Spark UI clues

- The **SQL / DataFrame** tab shows the query plan and links to the jobs and
  stages it produced — the whole path in one place.

## Staff engineer notes

- Being able to name each transition (and *where* it happens — driver vs.
  executor) is the difference between a memorized diagram and real understanding.

## 30-second revision

- Code → Catalyst (driver) → physical plan → schedulers → executors → results.
- Planning on the driver; execution on the executors; trigger is an action.

## Memory hooks

- **Plan on the driver, run on the executors.**
