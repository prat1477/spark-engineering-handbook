---
title: "Companion Module 1 — Spark Architecture and Execution Fundamentals"
description: Interview-companion index for Spark's architecture and execution model, derived from Mastery Module 1.
status: draft
audience: advanced
tags: [module-1, interview, companion, architecture, execution]
owner: "@spark-handbook/maintainers"
created: 2026-07-22
updated: 2026-07-22
---

# Companion Module 1 — Spark architecture and execution fundamentals

Rapid-revision view of
[Mastery Module 1](../../01-engineering-mastery/module-01-spark-architecture/index.md).
Each chapter compresses one lesson into interview-ready recall.

## The one mental model

```text
Driver plans  →  Catalyst optimizes  →  schedulers slice work  →  executors run it
one action → one job → stages (split at shuffles) → tasks (one per partition)
```

## Chapters

| # | Chapter | One-line recall |
| --- | --- | --- |
| 1 | [Why Spark](01-why-spark.md) | In-memory + DAG + unified engine beat MapReduce. |
| 2 | [Hadoop vs. Spark](02-hadoop-vs-spark.md) | Memory vs. disk between steps; DAG vs. fixed map/reduce. |
| 3 | [Driver, executors, and worker nodes](03-driver-executors-and-worker-nodes.md) | Driver plans; executors execute; workers host executors. |
| 4 | [SparkSession vs. SparkContext](04-sparksession-vs-sparkcontext.md) | Session = SQL/DataFrame API; Context = execution + schedulers. |
| 5 | [Lazy evaluation](05-lazy-evaluation.md) | Transformations build a plan; actions run it. |
| 6 | [DataFrames](06-dataframes.md) | A DataFrame is a schema + a plan, not data. |
| 7 | [Jobs, stages, and tasks](07-jobs-stages-and-tasks.md) | Action → job → stages → tasks. |
| 8 | [DAG scheduler](08-dag-scheduler.md) | Turns lineage into stages at shuffle boundaries. |
| 9 | [Task scheduler](09-task-scheduler.md) | Pushes tasks to executors; handles locality and retries. |
| 10 | [End-to-end execution](10-end-to-end-execution.md) | Code → Catalyst → physical plan → schedulers → executors. |
| 11 | [Spark UI basics](11-spark-ui-basics.md) | Jobs / Stages / SQL / Executors / Storage tabs. |
| 12 | [Partitions](12-partitions.md) | Partition count drives task count drives parallelism. |

## See also

- [Interview Companion overview](../index.md)
- [Mastery Module 1](../../01-engineering-mastery/module-01-spark-architecture/index.md)
- [Glossary](../../../90-reference/glossary.md)
