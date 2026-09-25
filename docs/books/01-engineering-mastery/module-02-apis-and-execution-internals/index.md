---
title: "Module 2 — Spark APIs and Query Execution Internals"
description: Module overview and lesson index for how Spark's APIs evolved and how a query becomes distributed work.
status: draft
audience: intermediate
tags: [module-2, apis, catalyst, execution, internals]
owner: "@spark-handbook/maintainers"
created: 2026-07-21
updated: 2026-09-25
---

# Module 2 — Spark APIs and Query Execution Internals

Module 1 built the mental model of Spark's architecture. This module goes one
level deeper: **why the APIs evolved the way they did** and **how a high-level
query turns into distributed work** through Catalyst, physical plans, and RDDs.

## Learning objectives

After this module you can explain:

- The evolution from [RDDs](../../../90-reference/glossary.md#rdd) to
  [DataFrames](../../../90-reference/glossary.md#dataframe) to
  [Datasets](../../../90-reference/glossary.md#dataset), and the trade-offs of each
- The [query execution](../../../90-reference/glossary.md#query-execution) lifecycle
  and where [Catalyst](../../../90-reference/glossary.md#catalyst) fits
- How [logical plans](../../../90-reference/glossary.md#logical-plan) become
  [physical plans](../../../90-reference/glossary.md#physical-plan) and then RDDs
- The row formats Spark uses internally
  ([InternalRow](../../../90-reference/glossary.md#internalrow) vs.
  [UnsafeRow](../../../90-reference/glossary.md#unsaferow))
- Why [shuffle](../../../90-reference/glossary.md#shuffle) and
  [data skew](../../../90-reference/glossary.md#data-skew) dominate real-world
  performance, and how to reason about them from the Spark UI
- How executor memory, dynamic allocation, and YARN capacity constrain the work
  exposed by partitions
- How to read a [physical plan](../../../90-reference/glossary.md#physical-plan)
  (`explain()`) and confirm it with Spark UI metrics

## Pipeline at a glance

```mermaid
flowchart TD
  df[DataFrame / Dataset / SQL] --> qe[QueryExecution]
  qe --> logical[Logical plan]
  logical --> catalyst[Catalyst optimizer]
  catalyst --> physical[Physical plan]
  physical --> rdd["RDD[InternalRow]"]
  rdd --> dag[DAG scheduler]
  dag --> tasksched[Task scheduler]
  tasksched --> executors[Executors]
```

## Lessons

Each lesson maps to its canonical chapter in the
[Book 1 table of contents](../index.md).

| # | Lesson | Maps to chapter |
| --- | --- | --- |
| 1 | [Evolution of Spark APIs](01-evolution-of-spark-apis.md) | Ch 7 — Catalyst & Tungsten; Ch 8 — RDDs; Ch 9 — DataFrames and Datasets |
| 2 | [RDD execution engine internals](02-rdd-execution-engine-internals.md) | Ch 5 — Execution Model; Ch 8 — RDDs; Ch 20/24 — Shuffle & skew |
| 3 | [Spark SQL execution and Catalyst](03-spark-sql-execution-and-catalyst.md) | Ch 6 — Query Execution; Ch 7 — Catalyst & Tungsten; Ch 20 — Shuffle & Exchange |
| 4 | [Spark joins and shuffle deep dive](04-spark-joins-and-shuffle-deep-dive.md) | Ch 20 — Shuffle & Exchange; Ch 22 — Joins; Ch 24 — Skew & AQE |
| 5 | [Partitions, memory, dynamic allocation, and production debugging](05-partitions-memory-dynamic-allocation-and-production-debugging.md) | Ch 6 — Memory; Ch 19 — Diagnosis; Ch 20 — Partitioning; Ch 23 — Resource tuning |
| 6 | [EXPLAIN and physical plan reading](06-explain-and-physical-plan-reading.md) | Ch 7 — Catalyst plans; Ch 19 — Diagnosis; Ch 22 — Joins (plan patterns) |

_Further lessons are added here as they are authored. Lesson 3 is the execution
foundation — plans, the analyzer, Catalyst, physical planning, `Exchange`, stages,
tasks, whole-stage code generation, Tungsten, and UnsafeRow — and Lesson 4 builds
on it to cover the most expensive thing a query does: joining large datasets, with
the four join strategies, AQE, skew, and production disk/UI diagnosis. Lesson 5
turns those internals into a production framework for partition sizing, memory,
dynamic allocation, YARN constraints, and evidence-led debugging. Lesson 6 is the
EXPLAIN / physical-plan reading skill: recognizing those operators in `explain()`
output and pairing them with Spark UI evidence._

## Key takeaways

- The APIs are layers over the same engine: DataFrames and Datasets compile down
  to RDDs of rows.
- Catalyst _plans_ and optimizes; the schedulers and executors _run_ the result.
- Most performance problems are shuffle and skew problems, not "not enough
  executors" problems.

> **Production Insight**
> When a job is slow, start from the physical plan and the Spark UI, not from the
> cluster size. Skew and unnecessary shuffles cause far more incidents than an
> undersized cluster.

## See also

- [Module 1 — Spark Architecture and Execution Fundamentals](../module-01-spark-architecture/index.md)
- [Book 1 — Engineering Mastery](../index.md)
- [Glossary](../../../90-reference/glossary.md)
