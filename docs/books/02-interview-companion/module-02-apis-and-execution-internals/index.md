---
title: "Companion Module 2 — Spark APIs and Execution Internals"
description: Interview-companion index for Spark's API evolution and query execution internals, derived from Mastery Module 2.
status: draft
audience: advanced
tags: [module-2, interview, companion, apis, catalyst, execution]
owner: "@spark-handbook/maintainers"
created: 2026-07-22
updated: 2026-09-25
---

# Companion Module 2 — Spark APIs and execution internals

Rapid-revision view of
[Mastery Module 2](../../01-engineering-mastery/module-02-apis-and-execution-internals/index.md).
This is where most senior and staff Spark questions live: how a query becomes
distributed work, and why shuffle and skew dominate performance.

## The pipeline (memorize this)

```text
User Code → DataFrame → QueryExecution → Logical Plan → Catalyst
  → Physical Plan → SparkPlan.doExecute() → RDD[InternalRow]
  → DAGScheduler → TaskScheduler → Tasks → Executors
```

## Chapters

| # | Chapter | One-line recall |
| --- | --- | --- |
| 1 | [Evolution of Spark APIs](01-evolution-of-spark-apis.md) | RDD → DataFrame → Dataset; all compile down to RDDs of rows. |
| 2 | [RDD execution engine internals](02-rdd-execution-engine-internals.md) | Narrow pipelines, wide shuffles; #stages = #shuffles + 1; lineage recomputes. |
| 3 | [Spark SQL execution and Catalyst](03-spark-sql-execution-and-catalyst.md) | Plan → analyze → optimize → physical; unmet requirement ⇒ Exchange; codegen + UnsafeRow. |
| 4 | [Spark joins and shuffle deep dive](04-spark-joins-and-shuffle-deep-dive.md) | Joins co-locate keys via Exchange; BHJ vs SMJ; AQE + skew; buckets ≠ bytes. |
| 5 | [Partitions, memory, dynamic allocation, and production debugging](05-partitions-memory-dynamic-allocation-and-production-debugging.md) | Partitions expose work; cores supply slots; Spark requests; YARN decides. |
| 6 | [EXPLAIN and physical plan reading](06-explain-and-physical-plan-reading.md) | Plan is hypothesis; UI is evidence; Exchange ≈ shuffle; AQE ≠ final task count. |

_New Companion chapters are added here as Mastery Module 2 lessons are authored._

## See also

- [Interview Companion overview](../index.md)
- [Mastery Module 2](../../01-engineering-mastery/module-02-apis-and-execution-internals/index.md)
- [Glossary](../../../90-reference/glossary.md)
