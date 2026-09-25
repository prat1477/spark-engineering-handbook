---
title: "Lesson 6 — EXPLAIN and physical plan reading"
description: How to read Spark SQL physical plans in Java DataFrame workloads — FileScan, Exchange, joins, aggregation, Sort, Python operators, AQE — and use them with Spark UI evidence for production debugging.
status: draft
audience: advanced
tags: [module-2, explain, physical-plan, filescan, exchange, aqe, spark-ui, java, dataframe]
owner: "@spark-handbook/maintainers"
created: 2026-09-25
updated: 2026-09-25
---

# Lesson 6 — EXPLAIN and physical plan reading

A slow Spark job is not a mystery until you refuse to look at the plan. `explain()`
does not prove syntax is valid; it answers *how Spark intends to move and process
bytes*. Paired with Spark UI metrics, it is the fastest path from "the job is
slow" to a falsifiable hypothesis.

This chapter is the **EXPLAIN / physical-plan reading** skill that completes the
Module 2 performance sequence. Join strategies, shuffle mechanics, AQE limits,
memory, and YARN allocation are already taught in
[Lessons 3](03-spark-sql-execution-and-catalyst.md)–[5](05-partitions-memory-dynamic-allocation-and-production-debugging.md).
Here the work is to *recognize those concepts in plan text* and know which UI
metric confirms or rejects them.

## Overview

Examples use **Java `Dataset<Row>`** because that is the primary production API
in this handbook's target environment. Python appears only where a Python UDF
creates a JVM–Python boundary.

The running context is the same shared EMR cluster as Lesson 5: Iceberg/Parquet
tables, AQE enabled, `spark.sql.shuffle.partitions` often set high (examples use
200 or 2000), 4-core executors with 12 GB heap + 2 GB overhead, and concurrent
applications. Operator names below are Spark 3.x SQL physical-plan names; Iceberg
scans often appear as `BatchScan` rather than `FileScan`, with the same reading
method.

Keep these distinctions exact throughout:

```text
Spark partition  ≠ Iceberg table partition  ≠ Parquet file  ≠ Parquet row group
Partition pruning ≠ file-level data skipping ≠ Parquet row-group pruning
Predicate pushdown ≠ automatically identical to row-group pruning
Exchange ≈ shuffle / redistribution
spark.sql.shuffle.partitions ≠ final task count when AQE adapts
Shuffle ≠ spill
Cache ≠ checkpoint
```

## Learning objectives

After this lesson you can:

- Use `df.explain()` and `df.explain(true)` (and formatted modes) in Java.
- Distinguish parsed, analyzed, optimized, and physical plans without reciting
  Catalyst class names.
- Read [FileScan](../../../90-reference/glossary.md#filescan),
  [Exchange](../../../90-reference/glossary.md#exchange), `Sort`,
  [SortMergeJoin](../../../90-reference/glossary.md#sort-merge-join),
  [BroadcastHashJoin](../../../90-reference/glossary.md#broadcast-join),
  [ShuffledHashJoin](../../../90-reference/glossary.md#shuffled-hash-join),
  `HashAggregate`,
  [SortAggregate](../../../90-reference/glossary.md#sortaggregate),
  `BatchEvalPython`, `AdaptiveSparkPlan`, and
  [AQEShuffleRead](../../../90-reference/glossary.md#aqeshuffleread).
- Treat `Exchange` as a shuffle/redistribution boundary and judge whether the
  volume and distribution are reasonable.
- Recognize SMJ, BHJ, SHJ, and partial-plus-final aggregation patterns.
- Interpret `ReadSchema` and `PushedFilters` without claiming they prove
  row-group pruning.
- Combine the plan with Spark UI metrics instead of reading the plan in isolation.
- Explain why `spark.sql.shuffle.partitions = 2000` need not produce 2000 final
  tasks when AQE is on.

## A one-paragraph recap

From [Lesson 3](03-spark-sql-execution-and-catalyst.md): Catalyst plans; executors
run. Unmet distribution requirements insert `Exchange`. From
[Lesson 4](04-spark-joins-and-shuffle-deep-dive.md): SMJ shuffles and sorts both
large sides; BHJ broadcasts a genuinely small side; AQE can rewrite eligible
downstream work. From
[Lesson 5](05-partitions-memory-dynamic-allocation-and-production-debugging.md):
scan partitions ≠ shuffle partitions; shuffle ≠ spill; AQE coalescing can group
existing shuffle output into fewer reads; `maxExecutors` is not capacity.

---

## 1. Why EXPLAIN matters

`explain()` is not a syntax checker. It is how you inspect the *intended*
execution graph before (and after) an action.

A readable plan answers:

| Question | Where in the plan |
| --- | --- |
| What data will Spark scan? | `FileScan` / `BatchScan` path, format, filters |
| Which columns are read? | `ReadSchema` |
| Were filters pushed toward the source? | `PushedFilters` |
| Where does data redistribute? | `Exchange` / `BroadcastExchange` |
| Which join strategy? | `SortMergeJoin` / `BroadcastHashJoin` / `ShuffledHashJoin` |
| Where are sort and aggregation? | `Sort`, `HashAggregate`, `SortAggregate` |
| Is Python in the path? | `BatchEvalPython` (and related eval ops) |
| Is AQE involved? | `AdaptiveSparkPlan`, `AQEShuffleRead` |

A physical plan is a **hypothesis about execution**. Runtime numbers live in the
Spark UI. The combination is what a senior engineer uses; the plan alone is not
proof of cost.

> **Production Insight**
> When a job is slow, open `explain("formatted")` and the SQL/Stages tabs before
> changing shuffle partitions, executor memory, or cluster size. The plan tells
> you *which layer* to measure.

<!-- -->

> **Interview takeaway**
> "`explain()` shows how Spark intends to scan, shuffle, join, and aggregate. I
> use it to form a hypothesis, then confirm with Spark UI metrics."

---

## 2. EXPLAIN modes

In Java:

```java
Dataset<Row> df = orders
    .filter(col("status").equalTo("COMPLETED"))
    .select("customer_id", "amount");

df.explain();       // physical plan (simple)
df.explain(true);   // parsed + analyzed + optimized + physical
df.explain("formatted"); // numbered operators with details (preferred in production)
```

`Dataset.explain(String mode)` also accepts `extended`, `codegen`, and `cost`.
`explain(true)` is the boolean form of extended output: four conceptual stages.

```text
Parsed Logical Plan
        ↓
Analyzed Logical Plan
        ↓
Optimized Logical Plan
        ↓
Physical Plan
```

| Stage | What it is | What you use it for |
| --- | --- | --- |
| Parsed | Unresolved tree of names from the API/SQL | Confirm Spark parsed the query you think you wrote |
| Analyzed | Tables, columns, functions, and types bound ([analyzer](../../../90-reference/glossary.md#analyzer)) | Explain `AnalysisException`; see attribute ids |
| Optimized | Equivalent cheaper logical tree ([Catalyst](../../../90-reference/glossary.md#catalyst) rules) | Confirm pushdown/pruning *intent* at the logical layer |
| Physical | Executable operators, partitioning-aware | Join strategy, `Exchange`, scans, AQE wrapper |

Do not memorize Catalyst class names. If the analyzed plan is wrong, the query is
invalid or ambiguous. If the optimized plan still projects unused columns, column
pruning failed. If the physical plan has an unexpected `Exchange` or join
operator, that is the production conversation.

With AQE, `explain()` typically shows the **initial** adaptive plan. The SQL tab's
final plan is what actually ran. Lesson 3 already covered this trap; treat it as
standing doctrine.

> **Production Insight**
> Prefer `explain("formatted")` on large plans: numbered operators plus
> `PushedFilters` / output columns are easier to scan than a nested tree.

<!-- -->

> **Interview takeaway**
> "Parsed is names; analyzed is bound and typed; optimized is rewritten logic;
> physical is how it runs. `explain(true)` shows all four; AQE's final plan is in
> the UI, not necessarily in `explain()`."

---

## 3. FileScan

```java
Dataset<Row> result = orders
    .filter(col("status").equalTo("COMPLETED"))
    .select("customer_id", "amount");
```

Representative fragment (Parquet file source):

```text
*(1) Project [customer_id#12, amount#13]
+- *(1) Filter (isnotnull(status#14) AND (status#14 = COMPLETED))
   +- *(1) FileScan parquet [customer_id#12, amount#13, status#14]
        PushedFilters: [IsNotNull(status), EqualTo(status,COMPLETED)]
        ReadSchema: struct<customer_id:string,amount:double,status:string>
```

Iceberg tables more often show `BatchScan iceberg` with analogous pushed predicates
and a read schema. Read them the same way.

### What FileScan means operationally

[FileScan](../../../90-reference/glossary.md#filescan) (or `BatchScan`) is the
physical operator that **reads source data**. Everything upstream of a healthy
scan is still planning. Cost starts here: files opened, columns decoded, rows
that survive filters.

### ReadSchema and column pruning

`ReadSchema` lists columns the scan requested. If `orders` has sixty columns and
`ReadSchema` has three, that is evidence of
[column pruning](../../../90-reference/glossary.md#column-pruning). A wide
`ReadSchema` on a narrow `select` is a bug in the query or an optimizer-blind
expression (often a UDF) that forced extra columns.

`status` remaining in `ReadSchema` while the output project drops it is normal:
the filter still needs the column.

### PushedFilters and what they do *not* prove

`PushedFilters` means Spark handed those predicates to the data source/reader —
[predicate pushdown](../../../90-reference/glossary.md#predicate-pushdown). It does
**not** by itself prove Parquet row-group pruning occurred. Pushdown is the
broader mechanism of evaluating filters closer to IO. Whether a reader *skips*
work depends on format and statistics:

| Mechanism | What is skipped | Evidence |
| --- | --- | --- |
| Iceberg / Hive-style **partition pruning** | Whole Iceberg/Hive partitions whose partition values cannot match | Scan file count vs. table file count; partition filters in scan metadata |
| **File-level data skipping** | Individual data files whose min/max (or indexes) cannot match | Files scanned vs. files in the snapshot; Iceberg scan metrics |
| **Parquet row-group pruning** | Row groups inside a file whose statistics cannot match | Reader/footer behavior; not implied by `PushedFilters` alone |
| Residual **Filter** above the scan | Rows the reader still had to decode | Filter rows in / rows out in the SQL tab |

[Lesson 5](05-partitions-memory-dynamic-allocation-and-production-debugging.md)
already separated Spark partitions from Parquet row groups. A Spark scan partition
is an execution split; a row group is on-disk layout.

### Spark UI

SQL tab operator metrics for the scan: files, partitions, rows, bytes. If
`PushedFilters` look right but bytes are huge, the predicate may not be
statistics-friendly (UDF, `CAST` of partition column, `LIKE '%x%'`).

> **Production Insight**
> Confirm three independent facts: `ReadSchema` (columns), `PushedFilters`
> (intent), and UI files/bytes (what actually happened). Never treat one as proof
> of the other two.

<!-- -->

> **Interview takeaway**
> "`FileScan`/`BatchScan` is the read. `ReadSchema` is column pruning evidence.
> `PushedFilters` is pushdown intent, not proof of row-group pruning. Partition
> pruning, file skipping, and row-group pruning are different skip granularities."

---

## 4. Exchange

```text
HashAggregate(keys=[customer_id], functions=[sum(amount)])
+- Exchange hashpartitioning(customer_id, 200)
   +- HashAggregate(keys=[customer_id], functions=[partial_sum(amount)])
      +- FileScan parquet orders ...
```

[`Exchange`](../../../90-reference/glossary.md#exchange) is the physical operator
that **redistributes data**. `hashpartitioning(key, N)` is a
[shuffle](../../../90-reference/glossary.md#shuffle) and a stage boundary.
`BroadcastExchange` copies a relation to executors without that all-to-all shuffle.

A `groupBy("customer_id")` needs rows for the same customer in one downstream
partition. If the scan is not already clustered that way, the planner inserts
`Exchange`. That is Lesson 3's requirement-driven insertion, visible as text.

**Do not say "Exchange is bad."** Distributed aggregations and large-large joins
*need* redistribution. The engineering questions are:

- Is this shuffle required by the semantics, or did we fail to filter/project first?
- How many *bytes* move (Shuffle Write / Read), not only how many partitions?
- Is the distribution even, or is one partition a straggler?

```text
FileScan
   ↓
Exchange hashpartitioning(customer_id, 200)
   ↓
HashAggregate
```

### Spark UI

Stages tab: Shuffle Write on the map stage, Shuffle Read on the reduce stage.
Task-level shuffle bytes diagnose [skew](../../../90-reference/glossary.md#data-skew).

> **Production Insight**
> Count `Exchange` nodes first on a formatted plan. Each is a candidate stage
> boundary and a disk/network cost centre. Then measure bytes, not opinions.

<!-- -->

> **Interview takeaway**
> "`Exchange` means redistribution — usually a shuffle and a stage boundary. Shuffle
> can be necessary; I judge whether the volume and key distribution are reasonable."

---

## 5. SortMergeJoin

[Lesson 4](04-spark-joins-and-shuffle-deep-dive.md) explained *why* SMJ exists.
This section is how it **looks**:

```text
SortMergeJoin [customer_id#12], [customer_id#21]
:- Sort [customer_id#12 ASC NULLS FIRST], false, 0
:  +- Exchange hashpartitioning(customer_id#12, 200), ENSURE_REQUIREMENTS
:     +- FileScan parquet orders ...
+- Sort [customer_id#21 ASC NULLS FIRST], false, 0
   +- Exchange hashpartitioning(customer_id#21, 200), ENSURE_REQUIREMENTS
      +- FileScan parquet customers ...
```

Execution flow:

```text
orders                         customers
  ↓                              ↓
shuffle by customer_id         shuffle by customer_id
  ↓                              ↓
sort by customer_id            sort by customer_id
  ↓                              ↓
        SortMergeJoin (merge matching keys)
```

### Why two Exchanges

Both inputs were file-organized, not co-partitioned on `customer_id`. Each side
must hash-partition on the join key so matching keys land in the same destination
partition. One `Exchange` per side is the common large-large pattern. (Broadcast
or compatible bucketing/partitioning can remove one or both — Lesson 4.)

### Why both sides must be partitioned the same way

The merge is *per partition*. Partition 17 of orders is joined only with partition
17 of customers. That only works if both used the same partitioning function and
the same `N`.

### Why Sort

SMJ merges two **sorted** streams. `Sort` after `Exchange` satisfies that
ordering requirement. Sorting is not optional decoration; it is part of the
algorithm.

### Why SMJ does not build one huge hash table

Each task merges two sorted iterators for **one shuffle partition**. Memory is
bounded by sort buffers and merge state for that partition, which can
[spill](../../../90-reference/glossary.md#spill). That is why SMJ scales to two
large relations where a single global hash table would not.

### Cost

Shuffle volume (both sides) plus sort CPU/IO plus merge. Slow SMJ stages are often
shuffle bytes, sort spill, or one skewed partition — not "the join operator is
mysterious."

### Spark UI

Join stage: task duration, Shuffle Read per task, spill on `Sort`. SQL tab: rows
left vs. right.

> **Production Insight**
> Two `Exchange` + two `Sort` + `SortMergeJoin` is the textbook large-large join.
> Do not "optimize it away" until you know one side is small enough to broadcast
> *after* filter/project, or the tables are already co-partitioned.

<!-- -->

> **Interview takeaway**
> "SMJ hash-partitions both sides (two Exchanges), sorts each partition, then
> merges. It avoids a single huge hash table. I expect shuffle and sort cost, and
> I check skew and spill on those stages."

---

## 6. BroadcastHashJoin

```text
BroadcastHashJoin [customer_id], [customer_id], Inner, BuildRight
:- FileScan parquet orders ...
+- BroadcastExchange HashedRelationBroadcastMode(List(customer_id))
   +- FileScan parquet customers ...
```

```text
small relation
      ↓
BroadcastExchange  (driver collects, then broadcasts)
      ↓
each executor builds/uses a local hash table
      ↓
large relation scanned and probed locally
```

The main benefit: **the large side is not shuffled for the join.** Hash
partitioning (routing) and a hash table (lookup) remain different ideas —
[Lesson 5](05-partitions-memory-dynamic-allocation-and-production-debugging.md)
§7.

**Do not say: if one table is smaller, always broadcast it.** Broadcast fitness
depends on:

- **Post-filter/project size**, not table size on disk. A 50 GB table filtered to
  20 MB is a broadcast candidate; a "2 GB" dimension table that explodes after a
  join/UDF is not.
- **Executor [unified memory](../../../90-reference/glossary.md#unified-memory-model):**
  the build-side hash table competes with [execution memory](../../../90-reference/glossary.md#execution-memory)
  for aggregations/sorts on the same executor.
- **Concurrency:** many tasks and many applications broadcasting copies multiply
  memory.
- **Config:** `spark.sql.autoBroadcastJoinThreshold` and explicit hints. Threshold
  is a planner input, not a guarantee of safety under load.

A 2 GB broadcast is not automatically safe on 12 GB heap / 4 concurrent tasks /
~15 apps. Measure materialized size and peak execution memory.

### Spark UI

SQL tab: `BroadcastExchange` time and data size. Executors: memory/GC during the
join. Absence of large Shuffle Write on the *big* side is the expected win.

> **Production Insight**
> Before hinting `BROADCAST`, print the small side's size after the same
> filters/projects the join will see. Broadcast the *relation Spark will build*,
> not the table name in the catalog.

<!-- -->

> **Interview takeaway**
> "BHJ broadcasts a small build side and probes with the large side locally, avoiding
> the large-side shuffle. Smaller-on-disk is not sufficient: I need post-filter
> size, executor memory, and concurrent broadcast pressure."

---

## 7. Shuffled Hash Join

```text
ShuffledHashJoin [customer_id], [customer_id], Inner, BuildRight
:- Exchange hashpartitioning(customer_id, 200)
:  +- FileScan parquet orders ...
+- Exchange hashpartitioning(customer_id, 200)
   +- FileScan parquet customers ...
```

Both sides may be shuffled so keys co-locate. Each task builds a **hash table
from the build-side partition** and probes with the other side. Unlike SMJ, there
is no sort requirement. Unlike BHJ, there is no full-relation broadcast.

The build-side *partition* must fit in execution memory (with spill behavior
depending on version and operator). SHJ is not automatically faster than SMJ;
Spark chooses among strategies from estimates and, with AQE, runtime stats.
Do not claim Spark "always" picks SHJ for a given size band.

### Spark UI

Shuffle on both sides; look for build-side spill or OOMs in the join stage rather
than sort spill.

> **Production Insight**
> If you see SHJ, ask whether the build partitions are truly smaller than SMJ's
> sort buffers would have been. A mis-estimated build side is an SHJ-specific
> failure mode.

<!-- -->

> **Interview takeaway**
> "Shuffled Hash Join shuffles both sides and builds a per-partition hash table,
> skipping the SMJ sort. The build partition must be manageable. It is one
> candidate strategy, not a free upgrade."

---

## 8. Aggregation plans

```java
Dataset<Row> totals = orders
    .groupBy("customer_id")
    .sum("amount");
```

Conceptual physical pattern:

```text
HashAggregate (final: sum(amount))
   ↓
Exchange hashpartitioning(customer_id, 200)
   ↓
HashAggregate (partial: partial_sum(amount))
   ↓
FileScan
```

```text
partial aggregation on each input partition
      ↓
shuffle by customer_id
      ↓
final aggregation
```

Two `HashAggregate` nodes with an `Exchange` between them is **normal and good**:
map-side combine shrinks shuffle. [Lesson 3](03-spark-sql-execution-and-catalyst.md)
and [Lesson 5](05-partitions-memory-dynamic-allocation-and-production-debugging.md)
already used the 500 GB → 30 GB shuffle example. Large input does **not** imply
equally large shuffle.

[SortAggregate](../../../90-reference/glossary.md#sortaggregate) appears when Spark
aggregates by sorting rather than hashing (for example some grouping expressions
or fallbacks). Same logical two-phase idea may still apply; the memory profile is
sort buffers instead of a hash map.

Connect aggregation to:

- **[Execution memory](../../../90-reference/glossary.md#execution-memory):**
  groups × state size (`sum` compact; `collect_list` growing).
- **Spill:** hash map or sort runs overflowing the budget.
- **High cardinality:** more groups → more memory after the shuffle.
- **Skew:** one hot `customer_id` → one final aggregate task dominates. AQE
  skew-join handling does **not** fix generic `groupBy` skew (Lesson 5).

### Spark UI

Partial vs. final aggregate rows; Shuffle Write after partial agg; spill and peak
execution memory on the final aggregate stage; max vs. median task time.

> **Production Insight**
> If Shuffle Write is close to scan bytes, partial aggregation is not combining —
> high cardinality, poor key clustering in the input, or an aggregate that cannot
> combine. That is a query/data issue, not a `shuffle.partitions` issue first.

<!-- -->

> **Interview takeaway**
> "SQL aggregations are typically partial HashAggregate, Exchange, final
> HashAggregate. Shuffle can be much smaller than input. Memory follows groups and
> state, and hot keys skew the final stage."

---

## 9. Sort

```text
Exchange hashpartitioning(customer_id, 200)
   ↓
Sort [customer_id]
   ↓
SortMergeJoin
```

`Sort` consumes execution memory and CPU. Large sorts [spill](../../../90-reference/glossary.md#spill).
When a join stage is slow, split:

| If you see | First question |
| --- | --- |
| `Sort` under SMJ | Expected — is *this* sort spilling or skewed? |
| `Sort` with no SMJ / window / explicit `orderBy` | Why is ordering required? |
| Spill on Sort, low Shuffle Read | Sort buffers oversized for the partition |
| Spill on Sort, huge Shuffle Read on few tasks | Skew feeding the sort |

Window functions and `orderBy` before `write` also introduce `Sort` (sometimes
with a different partitioner). Do not assume every `Sort` is a join.

### Spark UI

Memory Bytes Spilled / Disk Bytes Spilled on the sort stage; GC time.

> **Production Insight**
> A slow SMJ is often the `Sort` (or the shuffle that feeds it), not the merge
> loop. Attribute metrics to the operator, not the join name.

<!-- -->

> **Interview takeaway**
> "`Sort` is required for SMJ and for explicit ordering. It is a first-class cost:
> I check whether it is expected and whether it spilled."

---

## 10. Python UDF operators

Java production jobs should prefer Catalyst expressions
(`org.apache.spark.sql.functions`). Python appears in mixed pipelines:

```python
df.withColumn("x", my_python_udf(col("description")))
```

Representative operator:

```text
BatchEvalPython
+- FileScan parquet ...
```

`BatchEvalPython` (and related `*EvalPython` operators) marks a **JVM ↔ Python
worker** boundary: rows (or Arrow batches) are serialized, executed in Python,
and returned. That costs CPU and can break whole-stage codegen fusion at the UDF
boundary ([Lesson 3](03-spark-sql-execution-and-catalyst.md)).

**Do not claim a Python UDF disables all Catalyst optimization or column pruning.**
The UDF is a **black-box expression**: Catalyst cannot inspect its body to push
*that* predicate into Parquet or to fold it. Surrounding operators can still be
optimized — scans, other filters, joins, unused-column pruning of columns the UDF
does not reference.

Pandas UDFs / Arrow batches reduce per-row Python-call overhead. They do not make
arbitrary Python logic as efficient as native Spark functions.

If an equivalent exists (`regexp_extract`, `to_timestamp`, `when`/`otherwise`),
use it. Then `BatchEvalPython` disappears from the plan.

### Spark UI

Python UDF stages: high CPU, modest shuffle, executor process memory (overhead
kills — Lesson 5). Confirm the operator is on the critical path.

> **Production Insight**
> Search formatted plans for `Python`. If it sits before a filter that could have
> been a native predicate, you paid the boundary *and* lost pushdown on that
> expression.

<!-- -->

> **Interview takeaway**
> "`BatchEvalPython` is a JVM–Python boundary. The UDF is opaque to the optimizer,
> but the rest of the query can still be optimized. Native expressions beat Pandas
> UDFs, which beat row-at-a-time Python UDFs."

---

## 11. AQE and AdaptiveSparkPlan

```text
AdaptiveSparkPlan isFinalPlan=false
+- ...
```

`AdaptiveSparkPlan` means
[AQE](../../../90-reference/glossary.md#adaptive-query-execution-aqe) wraps the
plan. `isFinalPlan=true` in the UI is the executed shape.

```text
spark.sql.shuffle.partitions = 2000
```

does **not** mean 2000 final downstream tasks. 2000 is the **initial** shuffle
partition count for eligible SQL exchanges. After map output statistics exist,
AQE can:

- **Coalesce** small shuffle partitions into fewer reduce reads.
- **Change eligible join strategy** (for example SMJ → BHJ when a side is actually
  small).
- **Split eligible skewed join partitions**.

```text
Exchange hashpartitioning(customer_id, 2000)
   ↓
AQEShuffleRead  (coalesced/split partition specs)
   ↓
HashAggregate / SortMergeJoin / ...
```

[AQEShuffleRead](../../../90-reference/glossary.md#aqeshuffleread) is adaptive
**consumption** of shuffle output that **already exists**. Coalescing 2000→200
does not imply Spark rewrote 2000 files into 200 new files (Lesson 5).

**AQE cannot magically undo a huge shuffle that has already been generated.** It
improves later decisions. Filter and prune *before* the `Exchange` if the write
is the problem.

### Spark UI

SQL tab: initial vs. final plan, number of shuffle partitions after coalesce,
join operator changes. Stages: actual task counts vs. 2000.

> **Production Insight**
> When someone says "we set shuffle partitions to 2000 so we have 2000 tasks,"
> open the *final* plan and the stage task count. Argue from those numbers.

<!-- -->

> **Interview takeaway**
> "`AdaptiveSparkPlan` means AQE. `shuffle.partitions` is the initial bucket
> count; `AQEShuffleRead` can consume that output with fewer or split tasks. AQE
> does not erase a shuffle already written."

---

## 12. Physical plan plus Spark UI

```text
Physical Plan   →  hypothesis (operators, boundaries, strategies)
Spark UI        →  evidence (bytes, time, skew, spill, task count)
Executor/YARN   →  capacity (slots, heap vs overhead, allocation)
```

| Plan operator | UI evidence |
| --- | --- |
| `FileScan` / `BatchScan` | Input size, files, partitions, rows |
| `Exchange` | Shuffle Write / Shuffle Read, stage boundary |
| `Sort` / `HashAggregate` / `SortAggregate` | Peak execution memory, spill |
| Join operators | Per-task shuffle read, duration distribution |
| `BroadcastExchange` | Broadcast size, driver/executor memory |
| `BatchEvalPython` | CPU, Python/process memory |
| `AdaptiveSparkPlan` / `AQEShuffleRead` | Final plan, actual task counts |

Do not interpret a plan in isolation: an SMJ that shuffled 2 GB evenly can be
fine; the same operator with 400 GB shuffle and two 35-minute tasks is not.

Then apply Lesson 5's capacity layer: enough tasks? enough slots? Spark request
vs. YARN refusal?

> **Production Insight**
> Write the hypothesis in one sentence ("SMJ shuffled both 400 GB sides; two
> partitions dominate Shuffle Read") before touching config. If the UI disagrees,
> discard the hypothesis.

<!-- -->

> **Interview takeaway**
> "The plan is the hypothesis; the UI is the evidence. I pair each operator with
> a metric — scan bytes, shuffle bytes, spill, task distribution, final AQE shape."

---

## 13. Production physical plan checklist

Work top to bottom. Stop when evidence explains wall-clock time.

### 1. Scan

Look for `FileScan` / `BatchScan`.

- What format (parquet, iceberg, …)?
- What `ReadSchema` / columns?
- Are filters in `PushedFilters`?
- Is Iceberg/Hive **partition pruning** happening (partition values)?
- Is **file-level skipping** happening (files in snapshot vs. files read)?
- How much data was actually scanned (UI bytes/files)?

### 2. Shuffle

Look for `Exchange`.

- Why is redistribution required?
- Shuffle Write / Read volume?
- Is the *initial* partition count reasonable, and what did AQE do to reads?
- Skew (max vs. median Shuffle Read)?

### 3. Join

Look for `BroadcastHashJoin`, `SortMergeJoin`, `ShuffledHashJoin`.

- Why this strategy (size estimates vs. actuals)?
- Is one side small enough to broadcast *safely*?
- Unnecessary shuffle (could filter first; already co-partitioned)?
- Join skew vs. merely large-even shuffle?

### 4. Aggregation

Look for `HashAggregate`, `SortAggregate`.

- Partial + final present?
- Group cardinality and state size?
- Spill? Hot keys?

### 5. Sort

- Required by SMJ, window, or `orderBy`?
- Spilling?

### 6. Python

Look for `BatchEvalPython`.

- Native Spark function instead?
- Did the UDF block pushdown of *its* predicate?

### 7. AQE

Look for `AdaptiveSparkPlan`, `AQEShuffleRead`.

- Final vs. initial plan?
- Coalesce? Join change? Eligible skew split?
- Remember: completed shuffle writes stay written.

> **Production Insight**
> The checklist is ordered because scan mistakes pollute every downstream number.
> Do not tune shuffle partitions until the scan and filters are honest.

<!-- -->

> **Interview takeaway**
> "I read scan → exchange → join/agg/sort → Python → AQE, and I attach a UI metric
> to each. Configuration comes last."

---

## 14. End-to-end example

```java
Dataset<Row> joined = orders.join(customers, "customer_id");
joined.explain("formatted");
```

Representative (initial) plan:

```text
AdaptiveSparkPlan
+- SortMergeJoin [customer_id], [customer_id]
   :- Sort [customer_id]
   :  +- Exchange hashpartitioning(customer_id, 200)
   :     +- FileScan parquet orders
   +- Sort [customer_id]
      +- Exchange hashpartitioning(customer_id, 200)
         +- FileScan parquet customers
```

How a staff engineer reads it, bottom-up:

```text
FileScan          → ingest each table (check ReadSchema / PushedFilters / bytes)
Exchange          → both sides shuffled on customer_id (stage boundary)
Sort              → SMJ ordering requirement
SortMergeJoin     → per-partition merge
AdaptiveSparkPlan → AQE may still coalesce reads or change strategy at runtime
```

Production-debugging sequence:

```text
1. Input size / files / scan filters
2. Shuffle size (both sides)
3. Task distribution (duration, shuffle read)
4. Skew (one/few partitions)
5. Spill on Sort / join
6. Join strategy still SMJ in the *final* plan?
7. Executor/cluster capacity (Lesson 5) if tasks are uniformly slow
8. AQE: final task count, join rewrite, skew split
```

> **Production Insight**
> This plan is not a defect. It is the default for two large unsynced inputs.
> Defects appear in the *numbers* attached to these operators.

<!-- -->

> **Interview takeaway**
> "I read SMJ plans bottom-up: scan, two shuffles, two sorts, merge, AQE wrapper.
> Then I walk input → shuffle → tasks → skew → spill → strategy → capacity → AQE."

---

## 15. Interview-level production scenarios

### Scenario A — Skewed join

```text
orders: 500 GB
customers: 2 GB
198 tasks → ~2 min
2 tasks   → ~35 min
high shuffle spill on the two tasks
```

**Diagnosis.** Task distribution is classic skew: two shuffle partitions carry
disproportionate keys (or a few hot `customer_id`s). Spill on those tasks is
symptom, not a separate root cause. Increasing `spark.sql.shuffle.partitions`
splits *even* keys into more buckets; a single hot key still hashes to one
partition and one task (Lesson 5). Broadcast *may* be appropriate for a **2 GB
post-filter** `customers` relation if unified memory and concurrent broadcasts
allow it — 2 GB is not automatically safe, but it is the right *question*. If
customers is 2 GB on disk but 40 GB after expansion, BHJ can OOM executors.
AQE skew join can split *eligible join* partitions; confirm it in the final plan.

### Scenario B — Excessive shuffle

```text
Input: 400 GB
Shuffle Write: 300 GB
```

**Before tuning partitions.** Why did almost all input bytes need to move?
Missing filter/project before `Exchange`; a UDF preventing pushdown; join of two
wide rows; aggregation that cannot combine (very high cardinality); unnecessary
`repartition`. Partition count changes bucket *count*, not automatically shuffle
*bytes* (Lesson 4). Measure `ReadSchema` width and rows entering the exchange.

### Scenario C — Python UDF

A transformation introduces `BatchEvalPython`.

**Impact.** JVM–Python serialization, lost fusion at the boundary, possible extra
columns in the scan if the UDF references them, no inspection of the UDF body for
pushdown. **Replace** with `org.apache.spark.sql.functions` when equivalent.
Pandas/Arrow UDFs are a mitigation, not parity with native expressions.

### Scenario D — Broadcast risk

A 2 GB relation is proposed for broadcast.

**Not automatically safe.** Check materialized size after filter/project, executor
heap, concurrent tasks (`executor.cores`), other execution memory (sorts/aggs),
how many executors receive a copy, and how many applications broadcast at once on
the shared 19-node cluster. Failure mode is executor heap pressure or container
overhead, not "the join operator is slow." Threshold config is not a cluster
memory budget.

> **Production Insight**
> Scenarios A–D fail different layers: A distribution, B data volume into shuffle,
> C optimizer-blind execution, D memory multiplication. Naming the layer is the
> senior skill.

<!-- -->

> **Interview takeaway**
> "One/few slow tasks → skew, not more executors. Shuffle bytes ≈ input → fix
> what enters the Exchange. `BatchEvalPython` → native expressions first. 2 GB
> broadcast → check post-filter size and executor memory, not table folklore."

---

## Common misconceptions

| Claim | Correction |
| --- | --- |
| `explain()` validates SQL | It shows intended plans; execution cost is in the UI |
| `explain()` is the final AQE plan | Often initial; SQL tab has `isFinalPlan=true` |
| `PushedFilters` proves row-group pruning | Pushdown intent ≠ row-group skip proof |
| Iceberg partition pruning = file skipping = row-group pruning | Three granularities |
| `Exchange` is a smell | It is redistribution; judge bytes and skew |
| Smaller table ⇒ broadcast | Post-filter size, memory, and concurrency decide |
| Two Exchanges in SMJ are a bug | Both sides must be co-partitioned |
| `shuffle.partitions=2000` ⇒ 2000 tasks | AQE may coalesce or split reads |
| AQE undoes a huge shuffle write | It adapts *later* consumption |
| Python UDF disables all optimization | UDF is opaque; neighbors can still optimize |
| Shuffle bytes = spill bytes | Different metrics (Lesson 5) |
| More partitions are always faster | Tiny tasks and extra files have cost |

## Revision notes

- Practice reading one formatted plan per day: circle every `Exchange`, name the
  join, check `ReadSchema`.
- Recite the scan skip ladder: partition prune → file skip → row-group prune →
  residual filter.
- Recite SMJ: two shuffles, two sorts, merge; BHJ: broadcast + local probe.
- Pair each operator with one UI metric from memory.

## Exercises

1. In Java, run `explain(true)` and `explain("formatted")` on a filter-project
   Iceberg read. Map parsed/analyzed/optimized/physical. Note `BatchScan` vs.
   `FileScan`.
2. Capture a `groupBy.sum` plan. Identify partial vs. final aggregate and compare
   scan bytes to Shuffle Write.
3. Capture an SMJ plan. For each `Exchange` and `Sort`, write the requirement it
   satisfies.
4. Force a Python UDF in a side experiment; show `BatchEvalPython` and which
   filters still pushed.
5. With AQE on, set `shuffle.partitions` to 2000, run a reducing aggregation, and
   record initial partitions vs. `AQEShuffleRead` / stage task count.

## Thought experiments

1. `PushedFilters` contains `EqualTo(status, COMPLETED)` but the scan still reads
   90% of files. What skip layer failed, and what would you inspect next?
2. AQE converts SMJ to BHJ after the first stage. What already happened, and what
   did AQE save?
3. Two applications each broadcast a 1.5 GB relation onto the same 12 GB
   executors. What fails first: planner threshold or runtime memory?
4. You see `SortAggregate` instead of `HashAggregate`. What changes in your
   spill investigation?

## EXPLAIN cheat sheet

```text
FileScan / BatchScan  → reading data (ReadSchema, PushedFilters, format)
Exchange              → shuffle / redistribution (stage boundary)
BroadcastExchange     → broadcasting a relation to executors
Sort                  → ordering (SMJ, windows, orderBy)
BroadcastHashJoin     → local hash join after broadcast
SortMergeJoin         → shuffle + sort + merge
ShuffledHashJoin      → shuffle + per-partition hash table
HashAggregate         → hash-based aggregation (often partial then final)
SortAggregate         → sort-based aggregation
BatchEvalPython       → JVM ↔ Python execution boundary
AdaptiveSparkPlan     → AQE wrapper (check final plan in UI)
AQEShuffleRead        → adaptive consumption of existing shuffle output
```

## Key takeaways

- `explain()` is how you inspect intended scans, shuffles, joins, and aggregates.
- Four stages: parsed → analyzed → optimized → physical; production reading
  centers on the physical plan plus AQE's *final* plan.
- `ReadSchema` ≈ column pruning evidence; `PushedFilters` ≈ pushdown intent.
- Partition pruning, file-level skipping, and row-group pruning are not the same.
- `Exchange` is redistribution; necessary shuffles are judged by bytes and skew.
- SMJ: two Exchanges, two Sorts, merge; BHJ: skip large-side shuffle if broadcast
  is truly safe; SHJ: shuffled hash table, no sort.
- Partial + final `HashAggregate` can make shuffle ≪ input.
- `Sort` is a billed operator; check spill.
- Python UDFs are optimizer-opaque at the expression, not a total optimization kill.
- `shuffle.partitions` is initial; AQE/`AQEShuffleRead` can change task counts.
- Plan + UI + capacity: hypothesis, evidence, then config.

## Source references

Pinned to **Apache Spark 3.5.x**:

- `sql/core/.../execution/QueryExecution.scala` — `explain` output assembly.
- `sql/core/.../execution/FileSourceScanExec.scala` / Iceberg `BatchScan`
  — scan, pushed filters, read schema.
- `sql/core/.../execution/exchange/ShuffleExchangeExec.scala` — `Exchange`.
- `sql/core/.../execution/joins/` — SMJ, BHJ, SHJ.
- `sql/core/.../execution/adaptive/` — `AdaptiveSparkPlan`, coalesce, skew join,
  `AQEShuffleRead`.
- `sql/core/.../execution/python/` — `BatchEvalPython`.

## See also

- [Lesson 5 — Partitions, memory, dynamic allocation, and production debugging](05-partitions-memory-dynamic-allocation-and-production-debugging.md)
  — capacity, AQE coalescing mechanics, shuffle vs. spill, YARN.
- [Lesson 4 — Spark joins and shuffle deep dive](04-spark-joins-and-shuffle-deep-dive.md)
  — why joins shuffle and how strategies are chosen.
- [Lesson 3 — Spark SQL execution and Catalyst](03-spark-sql-execution-and-catalyst.md)
  — analyzer, optimizer, physical planning, codegen.
- [Module 1 — Spark UI basics](../module-01-spark-architecture/11-spark-ui-basics.md).
- [Interview Companion — EXPLAIN and physical plan reading](../../02-interview-companion/module-02-apis-and-execution-internals/06-explain-and-physical-plan-reading.md).
- [Glossary](../../../90-reference/glossary.md).

## Terms introduced

- [AQEShuffleRead](../../../90-reference/glossary.md#aqeshuffleread)
- [FileScan](../../../90-reference/glossary.md#filescan)
- [SortAggregate](../../../90-reference/glossary.md#sortaggregate)
