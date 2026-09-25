---
title: "Companion 1 — Evolution of Spark APIs (RDD → DataFrame → Dataset)"
description: Interview-companion recall for Spark's API evolution and the query execution pipeline.
status: draft
audience: advanced
tags: [module-2, interview, companion, rdd, dataframe, dataset, catalyst, shuffle]
owner: "@spark-handbook/maintainers"
created: 2026-07-22
updated: 2026-07-22
---

# Companion 1 — Evolution of Spark APIs (RDD → DataFrame → Dataset)

**Canonical source:** [Mastery M2 L1 — Evolution of Spark APIs](../../01-engineering-mastery/module-02-apis-and-execution-internals/01-evolution-of-spark-apis.md).
This is the single richest interview topic in the handbook: it covers the API
layers *and* how a query becomes distributed work.

## Definition

Spark's user-facing APIs evolved as layers over one engine:
[RDD](../../../90-reference/glossary.md#rdd) (typed, unoptimized distributed
collection) → [DataFrame](../../../90-reference/glossary.md#dataframe)
(schema + optimizable plan) →
[Dataset](../../../90-reference/glossary.md#dataset) (typed DataFrame, JVM only).
All three ultimately execute as an `RDD[InternalRow]`.

## Why it exists

RDDs gave control but were opaque to optimization (arbitrary closures, JVM
objects, GC pressure). DataFrames added a schema and an expression tree so
[Catalyst](../../../90-reference/glossary.md#catalyst) and
[Tungsten](../../../90-reference/glossary.md#tungsten) could optimize; Datasets
added compile-time type safety back on top.

## Must remember

- **The pipeline (say it in one breath):**

```text
User Code → DataFrame → QueryExecution → Logical Plan → Catalyst
  → Physical Plan → SparkPlan.doExecute() → RDD[InternalRow]
  → DAGScheduler → TaskScheduler → Tasks → Executors
```

- **API comparison:**

| Dimension | RDD | DataFrame | Dataset |
| --- | --- | --- | --- |
| Schema | No | Yes | Yes |
| Optimized by Catalyst | No | Yes | Yes (column expressions) |
| Compile-time type safety | No | No | Yes (JVM only) |
| Row format | JVM objects | `UnsafeRow` | `UnsafeRow` |
| In PySpark | Yes | Yes | No |

- Catalyst *plans*; schedulers and executors *run*. The RDD appears **after**
  physical planning.
- **Narrow = no shuffle; wide = shuffle = stage boundary.**

## Interview traps

- "DataFrames are faster because they're in C/native." No — because Catalyst
  optimizes the plan and Tungsten generates JVM bytecode over compact
  `UnsafeRow`s.
- "PySpark DataFrames are slow like Python." DataFrame ops run in the JVM engine;
  only Python **UDFs** pay the serialization/interpreter cost.
- "Dataset is available in PySpark." No — the typed Dataset API is JVM-only;
  PySpark has DataFrame (= `Dataset[Row]`).
- "`cache()` runs immediately." It is lazy; the first *action* materializes it.
- "Adding executors fixes a slow job." Usually it's shuffle or skew, not cluster
  size.

## Frequently asked questions

- **Q: RDD vs. DataFrame vs. Dataset — when each?**
  **A:** DataFrame by default (optimized, cross-language); Dataset in Scala when
  you want type safety; RDD only for record-level logic or custom partitioning the
  structured API can't express — accepting loss of Catalyst optimization.
- **Q: What does Catalyst actually do?**
  **A:** Parses/analyzes to a logical plan, applies rule-based optimizations
  (predicate pushdown, column pruning, constant folding), does cost-based choices
  (e.g. join strategy), and emits a physical plan.
- **Q: What is a `UnsafeRow`?**
  **A:** Tungsten's compact, off-heap binary row format; it cuts memory and GC and
  feeds whole-stage code generation.
- **Q: Why do wide transformations create stages?**
  **A:** They need data from all partitions (a shuffle); the DAG scheduler ends
  the stage and inserts an exchange that writes to disk and fetches over the
  network.
- **Q: What is AQE?**
  **A:** [Adaptive Query Execution](../../../90-reference/glossary.md#adaptive-query-execution-aqe)
  re-optimizes at runtime using actual shuffle statistics — coalescing partitions,
  switching joins, and splitting skewed partitions.

## Spark UI clues

| Concept | Where in the UI |
| --- | --- |
| The plan | SQL / DataFrame tab (physical plan + per-operator metrics) |
| Shuffle | Stages tab → shuffle read/write bytes; an `Exchange` node in the plan |
| Skew | Stages tab → task max duration ≫ median in the shuffle stage |
| Spill | Stages tab → spill (memory/disk) columns |
| Codegen | SQL plan nodes wrapped in `WholeStageCodegen` |
| AQE | SQL plan shows `AdaptiveSparkPlan` and coalesced/skew-split partitions |

## Performance notes

- Prefer built-in expressions over Python UDFs so Catalyst optimizes and Tungsten
  generates code.
- Cut shuffles: broadcast the small side of a join
  (`spark.sql.autoBroadcastJoinThreshold`, default 10 MiB), pre-aggregate, and
  keep AQE on.
- Fix skew with salting, AQE skew join handling, or broadcast; don't just add
  partitions.

## Production notes

- Lakehouse formats (Delta, Iceberg, Hudi) sit on the DataFrame API and add
  ACID/time travel; managed platforms (Databricks, EMR) tune AQE and shuffle by
  default.
- When a job is slow, start from the **physical plan and the Spark UI**, not the
  cluster size — skew and needless shuffles cause more incidents than undersized
  clusters.

## Staff engineer notes

- The three APIs are not competitors; they are layers over the same engine.
  Framing an answer as "it all compiles to `RDD[InternalRow]` after physical
  planning" shows you understand the stack.
- The strongest answers always return to the pipeline and name the mechanism:
  "it's a wide dependency, so the DAG scheduler ends the stage and inserts an
  exchange" beats "it shuffles."
- Know the cost hierarchy: shuffle and skew dominate; codegen and row format are
  constant-factor wins; API choice mostly matters through whether Catalyst can
  optimize it.

## 30-second revision

- RDD → DataFrame → Dataset: control → optimizable → typed; all become
  `RDD[InternalRow]`.
- Pipeline: Code → Catalyst → physical plan → RDD → DAG scheduler → task scheduler
  → executors.
- Catalyst plans; executors run. Narrow = no shuffle; wide = shuffle = stage break.
- Most performance problems are shuffle/skew problems.

## ASCII diagram

```text
User Code
   │  (DataFrame / Dataset / SQL)
   ▼
Catalyst ── logical → optimized → physical plan
   │
   ▼
RDD[InternalRow]        ← planning ends here (driver)
   │
   ▼
DAGScheduler → TaskScheduler → Tasks → Executors   ← execution (cluster)
```

## Memory hooks

- **"Plan, then run"** — Catalyst plans on the driver; executors run the RDD.
- **"A DataFrame is a query, not a table."**
- **"Narrow no move, wide must move"** — narrow deps stay put; wide deps shuffle.
