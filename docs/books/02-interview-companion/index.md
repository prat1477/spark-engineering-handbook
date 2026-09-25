---
title: "Book 2 — Spark Interview Companion"
description: A derived, high-signal interview view of the Engineering Mastery book — revise any Spark topic in a few minutes.
status: draft
audience: advanced
tags: [book, interview, companion, revision, derived]
owner: "@spark-handbook/maintainers"
created: 2026-07-22
updated: 2026-09-25
---

# Book 2 — Spark Interview Companion

The Interview Companion is a **derived view** of
[Book 1 — Engineering Mastery](../01-engineering-mastery/index.md), built for
**rapid interview preparation**. It lets a senior engineer revise an entire Spark
topic in a few minutes: concise, high-signal, and interview-focused.

> [!IMPORTANT]
> This book is **not a source of truth.** Every chapter is compressed from its
> matching Engineering Mastery chapter. It introduces no new Spark concepts; when
> Mastery changes, the corresponding Companion chapter is regenerated. For the
> "why" and the depth, follow the canonical link at the top of each chapter.

## How each chapter is structured

Every Companion chapter derives from one Engineering Mastery chapter and uses the
same fixed sections, so revision is predictable:

| Section | What it gives you |
| --- | --- |
| Definition | An interview-ready, one-breath definition. |
| Why it exists | The motivation, in a sentence or two. |
| Must remember | The facts you can never forget. |
| Interview traps | Misconceptions and tricky questions. |
| Frequently asked questions | The common questions, with tight answers. |
| Spark UI clues | Where this shows up when diagnosing. |
| Performance notes | Only the highest-impact optimization points. |
| Production notes | One or two practical operational insights. |
| Staff engineer notes | Observations that signal deep understanding. |
| 30-second revision | The whole topic, compressed for a final pass. |
| ASCII diagram | A redraw-from-memory sketch, where useful. |
| Memory hooks | Mnemonics and mental models, where useful. |

The full contract lives in
[`templates/chapter-interview-companion.md`](../../../templates/chapter-interview-companion.md).

## Chapters

Chapters mirror the Engineering Mastery modules and lessons one-to-one, so
numbering stays aligned and regeneration is mechanical.

### Module 1 — Spark architecture and execution fundamentals

Derived from
[Mastery Module 1](../01-engineering-mastery/module-01-spark-architecture/index.md).

| # | Companion chapter | Derived from |
| --- | --- | --- |
| 1 | [Why Spark](module-01-spark-architecture/01-why-spark.md) | Mastery M1 L1 |
| 2 | [Hadoop vs. Spark](module-01-spark-architecture/02-hadoop-vs-spark.md) | Mastery M1 L2 |
| 3 | [Driver, executors, and worker nodes](module-01-spark-architecture/03-driver-executors-and-worker-nodes.md) | Mastery M1 L3 |
| 4 | [SparkSession vs. SparkContext](module-01-spark-architecture/04-sparksession-vs-sparkcontext.md) | Mastery M1 L4 |
| 5 | [Lazy evaluation](module-01-spark-architecture/05-lazy-evaluation.md) | Mastery M1 L5 |
| 6 | [DataFrames](module-01-spark-architecture/06-dataframes.md) | Mastery M1 L6 |
| 7 | [Jobs, stages, and tasks](module-01-spark-architecture/07-jobs-stages-and-tasks.md) | Mastery M1 L7 |
| 8 | [DAG scheduler](module-01-spark-architecture/08-dag-scheduler.md) | Mastery M1 L8 |
| 9 | [Task scheduler](module-01-spark-architecture/09-task-scheduler.md) | Mastery M1 L9 |
| 10 | [End-to-end execution](module-01-spark-architecture/10-end-to-end-execution.md) | Mastery M1 L10 |
| 11 | [Spark UI basics](module-01-spark-architecture/11-spark-ui-basics.md) | Mastery M1 L11 |
| 12 | [Partitions](module-01-spark-architecture/12-partitions.md) | Mastery M1 L12 |

### Module 2 — Spark APIs and execution internals

Derived from
[Mastery Module 2](../01-engineering-mastery/module-02-apis-and-execution-internals/index.md).

| # | Companion chapter | Derived from |
| --- | --- | --- |
| 1 | [Evolution of Spark APIs](module-02-apis-and-execution-internals/01-evolution-of-spark-apis.md) | Mastery M2 L1 |
| 2 | [RDD execution engine internals](module-02-apis-and-execution-internals/02-rdd-execution-engine-internals.md) | Mastery M2 L2 |
| 3 | [Spark SQL execution and Catalyst](module-02-apis-and-execution-internals/03-spark-sql-execution-and-catalyst.md) | Mastery M2 L3 |
| 4 | [Spark joins and shuffle deep dive](module-02-apis-and-execution-internals/04-spark-joins-and-shuffle-deep-dive.md) | Mastery M2 L4 |
| 5 | [Partitions, memory, dynamic allocation, and production debugging](module-02-apis-and-execution-internals/05-partitions-memory-dynamic-allocation-and-production-debugging.md) | Mastery M2 L5 |
| 6 | [EXPLAIN and physical plan reading](module-02-apis-and-execution-internals/06-explain-and-physical-plan-reading.md) | Mastery M2 L6 |

_New Companion chapters are added here as their source chapters are authored in
Engineering Mastery._

## How to use this book

- **First pass:** read Engineering Mastery to build real understanding.
- **Revision:** use this book to compress and recall before an interview.
- **In the room:** the 30-second revision and memory hooks are your final glance.

## See also

- [Book 1 — Engineering Mastery](../01-engineering-mastery/index.md) — the source of truth.
- [Books map](../index.md) — ownership, dependencies, and learning order.
- [Glossary](../../90-reference/glossary.md) — one-line definitions of every term.
