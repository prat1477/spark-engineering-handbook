---
title: "Lesson 1 — Evolution of Spark APIs (RDD → DataFrame → Dataset)"
description: Why Spark evolved from RDDs to DataFrames and Datasets, how Catalyst fits the execution pipeline, and how DataFrames ultimately run as RDDs.
status: draft
audience: intermediate
tags: [module-2, apis, rdd, dataframe, dataset, catalyst, shuffle, skew]
owner: "@spark-handbook/maintainers"
created: 2026-07-21
updated: 2026-07-21
---

# Lesson 1 — Evolution of Spark APIs (RDD → DataFrame → Dataset)

## Overview

Spark exposes three ways to describe a computation:
[RDDs](../../../90-reference/glossary.md#rdd),
[DataFrames](../../../90-reference/glossary.md#dataframe), and
[Datasets](../../../90-reference/glossary.md#dataset). They are not three separate
engines — they are increasingly high-level ways of producing the _same_
underlying distributed work. This lesson explains why the APIs evolved, how
[Catalyst](../../../90-reference/glossary.md#catalyst) turns a query into a plan,
and why every DataFrame ultimately executes as an RDD of rows.

## Learning objectives

- Explain the evolution RDD → DataFrame → Dataset and the trade-offs of each.
- Describe the [query execution](../../../90-reference/glossary.md#query-execution)
  lifecycle and where Catalyst sits.
- Trace how a
  [logical plan](../../../90-reference/glossary.md#logical-plan) becomes a
  [physical plan](../../../90-reference/glossary.md#physical-plan) and then an RDD.
- Distinguish [InternalRow](../../../90-reference/glossary.md#internalrow) from
  [UnsafeRow](../../../90-reference/glossary.md#unsaferow).
- Reason about [shuffle](../../../90-reference/glossary.md#shuffle) and
  [data skew](../../../90-reference/glossary.md#data-skew) from the Spark UI.

## Why the APIs evolved

Each API solved a limitation of the one before it.

```mermaid
flowchart TD
  rdd["RDD<br/>Low-level, procedural, immutable"]
  df["DataFrame<br/>Schema + logical plan + Catalyst"]
  ds["Dataset (Scala/Java)<br/>Type safety + encoders + Catalyst"]
  rdd --> df --> ds
```

- **RDD** gives you full control but no schema, so Spark cannot optimize your
  code — it runs exactly the steps you wrote.
- **DataFrame** adds a schema and a logical plan, which lets Catalyst rewrite the
  query for you (reorder filters, prune columns, pick join strategies).
- **Dataset** keeps Catalyst's optimizations but adds compile-time type safety
  through [encoders](../../../90-reference/glossary.md#encoder). It is available
  only in the JVM languages (Scala and Java); PySpark exposes DataFrames instead.

## The core mental model

The single most important idea in Spark is the pipeline from a query to
executed tasks:

```mermaid
flowchart TD
  df[DataFrame / Dataset / SQL]
  qe[QueryExecution]
  lp[Logical plan]
  cat[Catalyst]
  pp[Physical plan]
  ex["SparkPlan.doExecute()"]
  rdd["RDD[InternalRow]"]
  dag[DAG scheduler]
  ts[Task scheduler]
  tasks[Tasks]
  exec[Executors]
  df --> qe --> lp --> cat --> pp --> ex --> rdd --> dag --> ts --> tasks --> exec
```

Read it as a sentence: _a DataFrame is turned into a plan, Catalyst optimizes the
plan, the physical plan produces an RDD of rows, and the schedulers turn that RDD
into tasks that executors run._

## Key concepts

### RDD

An RDD stores its [lineage](../../../90-reference/glossary.md#lineage),
partitions, dependencies, and the compute function needed to produce each
partition. It does **not** generally store the actual data — it describes how to
compute it. Data only lives in memory when you explicitly cache or persist it, in
which case the blocks are held by the executor's `BlockManager`.

### DataFrame

A DataFrame represents a _query_, not loaded data. It holds a schema and a
logical plan. Because of
[lazy evaluation](../../../90-reference/glossary.md#lazy-evaluation), nothing runs
until an [action](../../../90-reference/glossary.md#action) is invoked; up to that
point you are only building a description of the computation.

### Catalyst

Catalyst is Spark's optimizer. Given a logical plan, it applies rewrites such as:

- **Column pruning** — read only the columns the query needs.
- **Predicate pushdown** — push filters as close to the data source as possible.
- **Constant folding** — evaluate constant expressions once, at planning time.
- **Projection collapsing** — merge adjacent projections.
- **Join strategy selection** — choose broadcast, sort-merge, or shuffle-hash.

The rule to remember: **Catalyst plans; executors execute.** Catalyst never
touches your data — it only rewrites the plan.

### QueryExecution

`QueryExecution` is the object that walks a query through its phases:

```mermaid
flowchart LR
  parsed[Parsed logical plan] --> analyzed[Analyzed logical plan]
  analyzed --> optimized[Optimized logical plan]
  optimized --> physical[Physical plan]
```

RDDs are created only **after** the physical plan, through
`SparkPlan.doExecute()`. This is why the logical and physical plans you see in
`df.explain()` are descriptions — the RDD (and therefore the actual work) does
not exist until execution begins.

### Dataset

A Dataset is a DataFrame with a compile-time type. It uses
[encoders](../../../90-reference/glossary.md#encoder) to convert between the JVM
objects you work with and Spark's internal binary row format, giving type safety
without giving up Catalyst optimization. Datasets exist only in Scala and Java;
in Python, the DataFrame is the typed-enough, optimized API.

### InternalRow vs. UnsafeRow

Internally Spark does not move your language objects around — it moves rows in a
compact binary format.

- **`InternalRow`** is the _interface_ Spark uses for a row of data internally.
- **`UnsafeRow`** is the high-performance _implementation_: a compact binary
  layout (part of the Tungsten engine) that stores a row in a contiguous region
  of memory. It is cache- and CPU-friendly and avoids per-field object overhead.

### PySpark execution path

For DataFrame and SQL operations, PySpark builds the plan in Python and hands it
to the JVM; the heavy lifting happens in the JVM executors, not in Python.

```mermaid
flowchart TD
  py[Python code] --> py4j[Py4J bridge]
  py4j --> jvm[JVM driver]
  jvm --> cat[Catalyst]
  cat --> pp[Physical plan]
  pp --> rdd["RDD[InternalRow]"]
  rdd --> exec[Executors]
```

> **Performance note**
> This is why PySpark DataFrame code performs like Scala: the operations run in
> the JVM. The main exception is plain Python UDFs, which serialize rows out to a
> Python worker process per row — prefer built-in functions or Arrow-based pandas
> UDFs to stay on the fast path.

## Shuffle

A [shuffle](../../../90-reference/glossary.md#shuffle) redistributes data across
the cluster so that rows with matching keys end up colocated on the same
partition. It is required whenever a computation needs data from more than one
partition to be brought together, for example:

- `groupBy` and `reduceByKey`
- `repartition`
- most joins

Shuffle is expensive because it writes data to disk and moves it over the
network. Spark minimizes it with techniques such as:

- **Broadcast joins** — send a small table to every executor to avoid shuffling
  the large one.
- **Partial (map-side) aggregation** — combine values locally before shuffling.
- **[Adaptive Query Execution (AQE)](../../../90-reference/glossary.md#adaptive-query-execution-aqe)**
  — adjust the plan at runtime using actual statistics.
- **Bucketing and partitioning** — pre-organize data so joins avoid a shuffle.

## Data skew

[Data skew](../../../90-reference/glossary.md#data-skew) happens when one key (or
a few keys) has far more rows than the others, so one partition — and therefore
one [task](../../../90-reference/glossary.md#task) — does most of the work.

Typical symptoms:

- One task runs much longer than its siblings in the same stage.
- One shuffle partition is far larger than the rest.

Ways to address it:

- AQE skew handling (splits large shuffle partitions automatically).
- **Salting** — add a random prefix to hot keys to spread them across partitions.
- Broadcast joins (remove the shuffle entirely when one side is small).
- Better partitioning of the input.
- Incremental processing (smaller, more frequent batches).

> **Production note**
> Adding executors does **not** fix skew. A single oversized partition still runs
> as one task on one core; more executors just sit idle while it finishes.

## Reading it in the Spark UI

The abstractions above map directly onto what you see in the UI, which makes the
UI the fastest way to diagnose a job:

| Concept | Appears in the Spark UI as |
| --- | --- |
| [Action](../../../90-reference/glossary.md#action) | A **job** |
| Exchange (shuffle) | A **stage boundary** with a shuffle read/write |
| [Partition](../../../90-reference/glossary.md#partition) | A **task** |
| [Executor](../../../90-reference/glossary.md#executor) | Where a task actually runs |

## Common misconceptions

| Claim | Why it is wrong |
| --- | --- |
| "A DataFrame stores data." | It stores a schema and a logical plan; data is materialized only on an action. |
| "DataFrames don't use RDDs." | They compile down to an `RDD[InternalRow]` after physical planning. |
| "Catalyst executes queries." | Catalyst only plans and optimizes; the schedulers and executors run the work. |
| "More executors solve skew." | A single large partition still runs as one task; extra executors idle. |
| "`df.explain()` shows execution." | It shows the plan, not runtime behavior — use the Spark UI and metrics for that. |

> **Interview tip**
> If you can explain the sentence _"DataFrame → QueryExecution → Catalyst →
> physical plan → RDD → scheduler → tasks → executors"_ and say what each arrow
> does, you can answer most "how does Spark work?" questions.

## Diagnosing a slow job: a checklist

1. Open the Spark UI and find the slowest **stage**.
2. Compare **task durations** within that stage (look for one long task = skew).
3. Check **shuffle** read/write sizes on the stage boundaries.
4. Look for **skew** (one partition much larger than the rest).
5. Review the **physical plan** (`df.explain()`), not just the code.
6. Verify the chosen **join strategy** and whether **AQE** kicked in.

## Key takeaways

- RDD, DataFrame, and Dataset are layers over one engine; the higher layers add
  schema, optimization, and (for Datasets) type safety.
- The central pipeline is: DataFrame → QueryExecution → Catalyst → physical plan
  → `RDD[InternalRow]` → DAG scheduler → task scheduler → tasks → executors.
- Catalyst plans; executors execute; RDDs appear only after physical planning.
- Shuffle and skew — not cluster size — drive most real-world performance
  problems.

## See also

- Previous: [Module 1 — Spark Architecture and Execution Fundamentals](../module-01-spark-architecture/index.md)
- Related: [Lazy evaluation](../module-01-spark-architecture/05-lazy-evaluation.md)
  · [DataFrames](../module-01-spark-architecture/06-dataframes.md)
  · [DAG scheduler](../module-01-spark-architecture/08-dag-scheduler.md)
- [Module 2 overview](index.md) · [Glossary](../../../90-reference/glossary.md)

## Terms introduced

- [RDD](../../../90-reference/glossary.md#rdd),
  [Dataset](../../../90-reference/glossary.md#dataset),
  [encoder](../../../90-reference/glossary.md#encoder)
- [Query execution](../../../90-reference/glossary.md#query-execution),
  [logical plan](../../../90-reference/glossary.md#logical-plan),
  [physical plan](../../../90-reference/glossary.md#physical-plan)
- [InternalRow](../../../90-reference/glossary.md#internalrow),
  [UnsafeRow](../../../90-reference/glossary.md#unsaferow)
- [Shuffle](../../../90-reference/glossary.md#shuffle),
  [data skew](../../../90-reference/glossary.md#data-skew),
  [Adaptive Query Execution (AQE)](../../../90-reference/glossary.md#adaptive-query-execution-aqe),
  [lineage](../../../90-reference/glossary.md#lineage)
