---
title: "Module 1 — Spark Architecture and Execution Fundamentals"
description: Module overview and lesson index for Spark's architecture and execution model.
status: draft
audience: beginner
tags: [module-1, architecture, execution, foundations]
owner: "@spark-handbook/maintainers"
created: 2026-07-17
updated: 2026-07-17
---

# Module 1 — Spark Architecture and Execution Fundamentals

The first module builds the mental model everything else rests on: how Apache
Spark is structured and how it turns your code into distributed work.

## Learning objectives

After this module you can explain:

- Why Spark exists and how it differs from Hadoop MapReduce
- The roles of the [driver](../../../90-reference/glossary.md#driver),
  [executors](../../../90-reference/glossary.md#executor), and
  [worker nodes](../../../90-reference/glossary.md#worker-node)
- [SparkSession](../../../90-reference/glossary.md#sparksession) vs.
  [SparkContext](../../../90-reference/glossary.md#sparkcontext)
- [Lazy evaluation](../../../90-reference/glossary.md#lazy-evaluation) and
  [DataFrames](../../../90-reference/glossary.md#dataframe) at a high level
- [Jobs, stages, and tasks](../../../90-reference/glossary.md#job), the
  [DAG scheduler](../../../90-reference/glossary.md#dag-scheduler), and the
  [task scheduler](../../../90-reference/glossary.md#task-scheduler)
- End-to-end execution, the Spark UI, and
  [partitions](../../../90-reference/glossary.md#partition)

## Architecture at a glance

```mermaid
flowchart TD
  app[Application] --> session[SparkSession]
  session --> catalyst[Catalyst]
  catalyst --> context[SparkContext]
  context --> dag[DAG scheduler]
  dag --> tasksched[Task scheduler]
  tasksched --> executors[Executors]
```

## Lessons

Each lesson maps to its canonical chapter in the
[Book 1 table of contents](../index.md).

| # | Lesson | Maps to chapter |
| --- | --- | --- |
| 1 | [Why Spark](01-why-spark.md) | Ch 1 — Introduction |
| 2 | [Hadoop vs. Spark](02-hadoop-vs-spark.md) | Ch 1 — Introduction |
| 3 | [Driver, executors, and worker nodes](03-driver-executors-and-worker-nodes.md) | Ch 4 — Cluster Architecture |
| 4 | [SparkSession vs. SparkContext](04-sparksession-vs-sparkcontext.md) | Ch 4 — Cluster Architecture |
| 5 | [Lazy evaluation](05-lazy-evaluation.md) | Ch 3 — Core Concepts |
| 6 | [DataFrames](06-dataframes.md) | Ch 9 — DataFrames and Datasets |
| 7 | [Jobs, stages, and tasks](07-jobs-stages-and-tasks.md) | Ch 5 — Execution Model |
| 8 | [DAG scheduler](08-dag-scheduler.md) | Ch 5 — Execution Model |
| 9 | [Task scheduler](09-task-scheduler.md) | Ch 5 — Execution Model |
| 10 | [End-to-end execution](10-end-to-end-execution.md) | Ch 5 — Execution Model |
| 11 | [Spark UI basics](11-spark-ui-basics.md) | Ch 19 — Measuring Performance |
| 12 | [Partitions](12-partitions.md) | Ch 5 / Ch 20 |

## Key takeaways

- The driver plans; executors execute.
- Catalyst optimizes; SparkContext schedules.
- SparkSession is the SQL entry point.
- One action creates one job; job → stage → task; one task → one partition.
- Lazy evaluation delays execution until an action.

> **Production Insight**
> Large organizations usually run Spark through orchestrated jobs and internal
> platforms rather than interactive notebooks.

## See also

- [Book 1 — Engineering Mastery](../index.md)
- [Glossary](../../../90-reference/glossary.md)
