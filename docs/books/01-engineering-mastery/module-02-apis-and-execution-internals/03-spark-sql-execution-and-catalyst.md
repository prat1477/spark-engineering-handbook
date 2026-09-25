---
title: "Lesson 3 — Spark SQL execution and Catalyst"
description: How Spark turns DataFrame code into distributed work — logical plans, the analyzer, Catalyst optimization, physical planning, Exchange and shuffle, stages and tasks, whole-stage code generation, Tungsten, UnsafeRow, and end-to-end execution.
status: draft
audience: advanced
tags: [module-2, catalyst, logical-plan, physical-plan, exchange, shuffle, codegen, tungsten, unsaferow, execution]
owner: "@spark-handbook/maintainers"
created: 2026-08-10
updated: 2026-08-10
---

# Lesson 3 — Spark SQL execution and Catalyst

When you write `df.filter(...).groupBy(...).sum(...)`, nothing runs. Spark builds
a description of the computation, rewrites it, compiles it into a distributed
execution strategy, and only then moves a single byte of your data. This lesson
is the complete story of that translation — the **execution foundation** you need
before reasoning about joins, skew, or any production performance problem.

## Overview

Most Spark performance and debugging questions reduce to one skill: being able to
look at code, predict the plan, and map that plan onto stages, tasks, and bytes on
disk. That skill is what this lesson builds.

We follow one mental model from start to finish:

```text
PySpark / DataFrame API
        ↓
Logical Plan          (what you asked for)
        ↓
Analysis              (resolve columns, tables, functions, types)
        ↓
Catalyst Optimization (rewrite the plan to an equivalent cheaper one)
        ↓
Physical Plan         (how Spark will actually run it)
        ↓
Stages                (split at Exchange / shuffle boundaries)
        ↓
Tasks                 (one per partition)
        ↓
Executors             (run tasks; whole-stage codegen over UnsafeRow)
        ↓
Actual execution      (read → process → shuffle/output)
```

Pinned to **Apache Spark 3.5.x** with [AQE](../../../90-reference/glossary.md#adaptive-query-execution-aqe)
enabled. The running production context is your cluster: **AWS EMR with Apache
Iceberg, 19 nodes, ~500 GB local disk per node, ~15 concurrent Spark applications,
dynamic allocation, large shuffle workloads, some large persisted RDDs and
`localCheckpoint` usage, and occasional node disk pressure.**

Scope note: this lesson deliberately stops short of join *strategies*. Broadcast
Hash Join, Sort Merge Join, and skew belong to
[Lesson 4](04-spark-joins-and-shuffle-deep-dive.md), which builds directly on the
foundation laid here.

## Learning objectives

After this lesson you can:

- Explain exactly what Spark has and has not done after a chain of
  transformations.
- Describe the analyzer's job and the difference between an unresolved and a
  resolved [logical plan](../../../90-reference/glossary.md#logical-plan).
- Name the major [Catalyst](../../../90-reference/glossary.md#catalyst)
  optimizations and explain why they run before execution.
- Read a [physical plan](../../../90-reference/glossary.md#physical-plan) and
  explain why one logical operation has several physical implementations.
- Explain what [`Exchange`](../../../90-reference/glossary.md#exchange) means, why
  it creates a [shuffle](../../../90-reference/glossary.md#shuffle), and why that
  produces local files.
- Map plans onto [stages](../../../90-reference/glossary.md#stage),
  [tasks](../../../90-reference/glossary.md#task), and
  [executors](../../../90-reference/glossary.md#executor).
- Explain [whole-stage code generation](../../../90-reference/glossary.md#whole-stage-code-generation),
  [Tungsten](../../../90-reference/glossary.md#tungsten), and
  [UnsafeRow](../../../90-reference/glossary.md#unsaferow) *correctly*, and how they
  relate.
- Distinguish `shuffle_*`, `rdd_*`, and `temp_*` files in the
  [BlockManager](../../../90-reference/glossary.md#blockmanager) and act on the
  difference.

---

## 1. From the DataFrame API to a logical plan

### What actually happens when you write a transformation

Consider:

```python
df = spark.read.parquet("/lake/orders")
df = df.filter("amount > 1000")
df = df.select("customer_id", "amount")
```

After these three lines, Spark has:

- **Read the schema** of the Parquet dataset (a metadata operation — it touched
  the footer/catalog, not your rows).
- **Built a tree** describing the requested computation.

And Spark has **not**:

- Read any data rows.
- Filtered anything.
- Started a job, stage, or task.
- Contacted an executor to do work.

Each transformation returns a **new DataFrame** wrapping a **new logical plan
node** whose child is the previous plan. A DataFrame is a *query description*, not
a collection of rows.

```text
  df.select(...)          Project [customer_id, amount]
        │                        │
  df.filter(...)   ─────▶   Filter (amount > 1000)
        │                        │
  spark.read...            Relation parquet /lake/orders

  (the tree grows upward; nothing has executed)
```

### Why laziness is a design choice, not laziness

[Lazy evaluation](../../../90-reference/glossary.md#lazy-evaluation) exists so
Spark can see the **whole query before deciding how to run it**. If `filter` ran
eagerly, Spark could not later decide to push that filter into the Parquet reader,
drop unused columns, or combine it with a neighbouring filter. Deferring execution
is what makes optimization possible.

Execution begins only at an [action](../../../90-reference/glossary.md#action)
(`count`, `collect`, `show`, `write`). One action → one
[job](../../../90-reference/glossary.md#job).

| Concept | What it is | Triggers execution? |
| --- | --- | --- |
| DataFrame | A schema + a logical plan | No |
| Transformation | Adds a node to the plan (`filter`, `select`, `join`) | No |
| Action | Requests a result (`count`, `write`, `collect`) | **Yes** |
| Logical plan | The tree describing *what* to compute | No |

> **Production Insight**
> A job that "hangs on `write`" is usually not slow I/O — it is every deferred
> transformation finally executing. When timing Spark code, time the *action*; the
> transformation lines are effectively free.

<!-- -->

> **Interview takeaway**
> "Transformations are lazy: each one returns a new DataFrame wrapping a larger
> logical plan, and nothing executes until an action. That's deliberate — Spark
> needs the whole query up front so Catalyst can optimize it."

---

## 2. The Catalyst analyzer

### Why analysis is a separate step

The plan you build from the API is **unresolved**: it contains names, not
verified references. When you write `df.select("custmer_id")`, Spark has no idea
yet that the column is misspelled — the parser/API happily recorded the string.
The [analyzer](../../../90-reference/glossary.md#analyzer) is the step that turns
names into real, typed references and decides whether the query is even
executable.

### What the analyzer resolves

```text
  UNRESOLVED logical plan                RESOLVED (analyzed) logical plan
  Project ['customer_id, 'amount]   ──▶  Project [customer_id#12L, amount#13]
  Filter ('amount > 1000)                Filter (amount#13 > cast(1000 as double))
  UnresolvedRelation [orders]            Relation orders[...] parquet
```

Specifically it resolves:

- **Tables/relations** — look up `orders` in the catalog (Hive metastore, Iceberg
  catalog, temp views).
- **Columns** — bind each name to a concrete attribute with a unique id
  (`amount#13`). The `#id` is how Spark distinguishes two columns with the same
  name from different sides of a join.
- **Functions** — resolve `sum`, `to_date`, UDFs against the function registry.
- **Data types** — assign types and insert implicit casts (comparing a `double`
  column to an integer literal inserts a cast).

Failures here are your familiar `AnalysisException`: unknown column, table not
found, ambiguous reference, type mismatch. They surface **before** any cluster
work — which is why a typo fails instantly rather than after 20 minutes.

### Where AQE and stats do not belong

Analysis is purely about *validity and binding*. It makes no cost decisions, no
join strategy choices, and moves no data. That comes later.

> **Interview takeaway**
> "The analyzer turns an unresolved logical plan into a resolved one: it looks up
> tables in the catalog, binds column names to typed attribute ids, resolves
> functions, and inserts casts. That's where `AnalysisException` comes from —
> before any cluster execution."

---

## 3. The Catalyst optimizer

### Why a query optimizer exists

You write queries for **clarity**; Spark must run them for **speed**. Those are
different shapes. Catalyst is a rule-based (plus, optionally, cost-based) engine
that repeatedly rewrites the resolved logical plan into an **equivalent** plan that
is cheaper to execute. Equivalent means: same results, different work.

Crucially: **Catalyst rewrites plans; it never touches your data.** It runs on the
[driver](../../../90-reference/glossary.md#driver), manipulating small tree
objects. No rows are read during optimization.

### The optimizations that matter in practice

**Predicate pushdown** — move filters as close to the data source as possible, so
rows are eliminated before they are read or shuffled.

```text
  BEFORE                              AFTER
  Filter (amount > 1000)              Project [...]
     │                                   │
  Project [...]            ──▶        Filter pushed into the scan
     │                                   │
  Scan orders (all rows)              Scan orders  PushedFilters: [amount > 1000]
```

With columnar formats and Iceberg, a pushed predicate can skip entire files and
row groups using min/max statistics — the filter never reads most of the data.

**Column (projection) pruning** — read only the columns the query needs.

```text
  orders has 60 columns; query uses 2
  Scan orders [customer_id, amount]     ← only 2 columns read from Parquet/Iceberg
```

This is often the single biggest I/O win on wide tables, and it directly shrinks
the bytes that later have to be shuffled.

**Constant folding** — evaluate constant expressions once at plan time:
`WHERE amount > 100 * 10` becomes `amount > 1000`.

**Expression simplification / boolean rewriting** — `NOT (a = b)` → `a != b`;
`true AND x` → `x`; removing double negations.

**Combining compatible filters** — two adjacent `filter` calls become one
conjunction, so the predicate is evaluated once per row.

**Removing unnecessary operations** — collapsing adjacent projections, eliminating
no-op sorts or redundant sub-plans.

### Why optimization must precede physical planning

Physical planning chooses *implementations* (which join algorithm, which
aggregation), and those choices depend on **how much data flows**. Pushing a filter
down before planning can turn a 500 GB input into a 5 GB input — which can change
the chosen strategy entirely. Optimize the logical shape first, then choose
physical operators for the optimized shape.

### Rule-based vs. cost-based

- **Rule-based (always on):** deterministic rewrites like the ones above. They are
  "always at least as good," so no statistics are needed.
- **Cost-based optimization (CBO)** (`spark.sql.cbo.enabled`, plus
  `ANALYZE TABLE ... COMPUTE STATISTICS`): uses row counts and column statistics to
  make *choices* — notably join order and strategy. Estimates matter here, so stale
  statistics produce bad plans.

> **Production Insight**
> On Iceberg, healthy table metadata and statistics do double duty: they let
> Catalyst estimate sizes and let the scan skip files. When a query suddenly reads
> far more than expected, check whether your predicate is actually in
> `PushedFilters` in the plan — a UDF or a non-pushable expression silently
> disables pushdown.

<!-- -->

> **Interview takeaway**
> "Catalyst is Spark's query optimizer. It rewrites the resolved logical plan into
> an equivalent cheaper plan — predicate pushdown, column pruning, constant
> folding, filter combining — using rules, plus cost-based choices when statistics
> exist. It plans only; it never processes data."

---

## 4. Physical planning

### Logical says *what*; physical says *how*

| | Logical plan | Physical plan |
| --- | --- | --- |
| Question answered | What does this query mean? | How will Spark execute it? |
| Nodes | `Filter`, `Project`, `Join`, `Aggregate` | `FileScan`, `HashAggregate`, `SortMergeJoin`, `Exchange` |
| Aware of partitioning? | No | **Yes** — knows distribution and ordering |
| Executable? | No | Yes — produces an `RDD[InternalRow]` |

Catalyst applies **strategies** that convert each logical operator into one or more
candidate physical operators, then selects among them.

### Why one logical operation has many physical implementations

A logical `Aggregate` says "group by customer and sum amount." Spark can do that
several ways:

```text
  logical:  Aggregate [customer_id], [sum(amount)]
                       │
        ┌──────────────┼──────────────────────┐
  HashAggregate            SortAggregate        ObjectHashAggregate
  (hash map in memory,     (sort then           (for typed/complex
   fastest; needs          aggregate; used       aggregation buffers)
   a hashable buffer)      when hashing isn't
                           possible)
```

The same is true for joins (a logical `Join` maps to several physical join
operators — the subject of [Lesson 4](04-spark-joins-and-shuffle-deep-dive.md)) and
for scans (a `Relation` becomes a `FileScan`/`BatchScan` with pushed filters and
pruned columns).

### The physical operators you will actually read

| Operator | Meaning |
| --- | --- |
| `FileScan` / `BatchScan` | Reading a source; shows `PushedFilters` and the column list |
| `Filter` / `Project` | Row-local predicate / column selection |
| `HashAggregate` | Aggregation via an in-memory hash map (usually appears twice: partial then final) |
| `Exchange` | **Data redistribution** — a shuffle or broadcast |
| `Sort` | Ordering within partitions (required by some operators) |
| `SortMergeJoin` / `BroadcastHashJoin` | Physical join implementations |
| `AdaptiveSparkPlan` | The AQE wrapper; shows initial vs. final plan |
| `*(n)` prefix | Whole-stage codegen group `n` (Section 8) |

### Distribution and ordering requirements

This is the key mechanism that *creates* shuffles. Each physical operator declares
what it **requires** of its children:

- `HashAggregate` (final) requires its input **clustered by** the grouping keys.
- `SortMergeJoin` requires both sides **clustered by** the join keys **and sorted**.

If a child does not already satisfy the requirement, the planner **inserts an
`Exchange`** (and a `Sort` if needed). That insertion is not arbitrary — it is
Spark satisfying a declared requirement.

```text
  HashAggregate(final) requires: clustered by customer_id
        │  child provides: unknown/file-based partitioning  ✗
        ▼
  planner inserts:  Exchange hashpartitioning(customer_id, 200)
```

### The two-phase aggregation pattern

Notice that aggregations usually appear **twice** in a plan:

```text
  HashAggregate(final:  sum(amount))          ← after the shuffle
     └─ Exchange hashpartitioning(customer_id, 200)
          └─ HashAggregate(partial: sum(amount))   ← BEFORE the shuffle
```

The partial aggregate pre-combines rows on the map side, so far fewer rows cross
the network. This is why `groupBy().sum()` shuffles much less than the raw row
count suggests, and why it behaves better than collecting raw values per key.

> **Production Insight**
> Read plans bottom-up and count `Exchange` nodes first — they tell you the stage
> count and where the cost is. `explain("formatted")` gives a numbered operator
> list plus details (pushed filters, output columns) that is far easier to read
> than the tree for large plans.

<!-- -->

> **Interview takeaway**
> "The logical plan says what the query means; the physical plan says how it runs.
> Catalyst maps each logical operator to candidate physical operators and picks
> one. Physical operators declare distribution and ordering requirements, and when
> a child doesn't satisfy them the planner inserts an `Exchange` — that's where
> shuffles come from."

---

## 5. Exchange and shuffle

### What `Exchange` means

`Exchange` is the physical operator that **redistributes data across the
cluster**. It appears in a plan whenever the data's current partitioning does not
match what the next operator requires. There are two kinds:

- **`Exchange hashpartitioning(keys, N)`** — a
  [shuffle](../../../90-reference/glossary.md#shuffle): repartition rows so all rows
  with the same key land in the same partition.
- **`BroadcastExchange`** — send a full copy of a small dataset to every executor
  (no shuffle).

`Exchange` is a **boundary**: data cannot flow through it in a pipeline, because
the downstream side cannot start until the upstream side has produced its output.

### Why Exchange creates a shuffle, physically

Take `groupBy("customer_id").sum("amount")`. Rows for customer 7 are scattered
across every input partition. To compute one correct sum, they must be brought
together:

```text
  MAP SIDE (stage N)                      REDUCE SIDE (stage N+1)
  each task, per output row:              each task R:
    bucket = hash(customer_id) % 200        fetch bucket R from EVERY map task
    write row into local shuffle file       merge and finish the aggregation
        │                                        ▲
        ▼                                        │
  shuffle_<id>_<map>_0.data  + .index  ──────────┘
  (written to executor-local disk, under blockmgr-*)
```

Two facts to internalize:

1. **The map side writes to local disk first.** Rows are not streamed directly
   over the network; they are materialized into shuffle files, then fetched.
2. **The fetch is all-to-all.** Reduce task R pulls its slice from every map task.

That is why shuffles are expensive (disk + network + a synchronization barrier)
and why they create the `shuffle_*` files that consume node-local disk.

### Three everyday examples

| Operation | Why an Exchange appears | Typical plan fragment |
| --- | --- | --- |
| `groupBy(k).agg(...)` | final aggregate requires clustering by `k` | `HashAggregate(final)` ← `Exchange hashpartitioning(k, 200)` ← `HashAggregate(partial)` |
| `join(other, "k")` | join requires both sides clustered by `k` | `Exchange` on **each** side (unless broadcast/bucketed) |
| `repartition(n)` / `repartition(col)` | you explicitly demanded a distribution | `Exchange RoundRobinPartitioning(n)` or `hashpartitioning(col, n)` |

Note the asymmetry worth remembering: a `groupBy` inserts **one** Exchange; a
non-broadcast join inserts **two** (one per side).

### Exchange is not caching, and shuffle files are not cache

This distinction causes real production confusion, so state it plainly:

| | Exchange / shuffle | cache / persist / checkpoint |
| --- | --- | --- |
| Purpose | **redistribute** data so the next operator can run | **reuse** data (or cut lineage) |
| Triggered by | the plan's distribution requirements | your explicit `cache()`/`persist()`/`checkpoint()` |
| Lifetime | the shuffle's job (served by the shuffle service) | until `unpersist`, eviction, or app end |
| Files | `shuffle_*.data` / `.index` | `rdd_*` blocks (disk-backed levels) |
| Shows in Storage tab | **No** | **Yes** |

Both live under the same `blockmgr-*` directories, which is exactly why people
misattribute disk usage. Section 12 makes this operational.

### The chain, stated once

```text
  Physical Plan ──▶ Exchange ──▶ Shuffle ──▶ BlockManager ──▶ executor-local disk
```

> **Production Insight**
> On a 19-node cluster with ~500 GB local disk per node and ~15 applications
> sharing it, in-flight shuffle files from several large jobs are the usual cause
> of disk pressure. They are *supposed* to be there while the job runs — the
> question is whether total concurrent shuffle demand fits the disk budget.

<!-- -->

> **Interview takeaway**
> "`Exchange` is the physical operator that redistributes data when an operator's
> required partitioning isn't already satisfied. It's implemented as a shuffle:
> map tasks hash rows into per-reduce-partition files on local disk, then reduce
> tasks fetch their slice from every map task. It's a stage boundary, and it's
> unrelated to caching even though both use the BlockManager."

---

## 6. Stages and tasks

### How Spark creates stages

The [DAG scheduler](../../../90-reference/glossary.md#dag-scheduler) walks the
execution graph and **cuts a new stage at every shuffle boundary**. Everything
between two boundaries — a chain of narrow, row-local operations — becomes a single
stage whose operators are pipelined together.

```text
  Scan → Filter → Project → PartialAgg │ Exchange │ FinalAgg → Write
  └──────────── Stage 0 ──────────────┘          └──── Stage 1 ────┘
                                        shuffle
                                       boundary
```

Rule of thumb: **number of stages = number of shuffles + 1** for a linear plan.

Why the boundary is mandatory: the reduce side cannot begin until the map side has
written *all* its output, because a reduce partition may receive rows from any map
task. That is a synchronization barrier, not a design accident.

### What a stage and a task actually are

- A **stage** is a set of identical tasks — the same operator pipeline applied to
  different partitions.
- A **task** is that pipeline applied to **exactly one
  [partition](../../../90-reference/glossary.md#partition)**. It is the unit of
  scheduling, of parallelism, and of retry.

```text
  Stage 1
    200 partitions
         ↓
    ~200 tasks          (one task per partition — always)
         ↓
    executors run them, limited by available cores
```

### Partitions, tasks, cores, executors

These four are constantly conflated. Pin them down with your cluster's numbers:

| Concept | Definition | Your cluster |
| --- | --- | --- |
| Partition | A slice of the data | e.g. 200 after a shuffle |
| Task | One partition's work | 200 tasks in that stage |
| Core | A task slot on an executor | 4 cores/executor |
| Executor | A JVM process running tasks | 5–10 per app (dynamic allocation) |

With 10 executors × 4 cores = **40 tasks run concurrently**; 200 tasks therefore run
in roughly 5 waves. Increasing partitions beyond available slots does not increase
parallelism — it increases the number of waves (and scheduling overhead).

### How executors receive tasks, and why the driver stays small

The [task scheduler](../../../90-reference/glossary.md#task-scheduler) **pushes**
tasks to executors with free slots (preferring
[data locality](../../../90-reference/glossary.md#data-locality)); executors never
pull work. Each task is a small serialized description — the operator pipeline plus
which partition to read — **not** data.

The driver therefore never receives your dataset. It holds plans, scheduling
metadata, and only whatever an action explicitly returns. This is why:

- `df.write...` returns almost nothing to the driver — executors write output
  directly to storage.
- `df.count()` returns one number per partition, then a sum.
- `df.collect()` on a large DataFrame **does** pull everything to the driver, and
  is the classic way to OOM it.

### Task failures and retries

Because a task is a deterministic function of one input partition, Spark can
simply **rerun it**. If a task fails (executor OOM, node loss, transient I/O), the
scheduler retries it — up to `spark.task.maxFailures` (default 4) — potentially on
another executor. If an executor is lost entirely, its running tasks are
rescheduled, and any *shuffle output* it produced must be regenerated unless the
[external shuffle service](../../../90-reference/glossary.md#external-shuffle-service)
still serves it.

Repeated `FetchFailedException` means shuffle output became unavailable; Spark
resubmits the missing map tasks of the earlier stage. Persistent retries usually
mean unhealthy nodes rather than a bad query.

> **Production Insight**
> With ~15 applications and dynamic allocation on 19 nodes, a node marked unhealthy
> (often from disk pressure) removes its executors and can trigger fetch failures
> and stage retries in *other* applications that were reading shuffle blocks from
> it. Cluster-level disk hygiene is a correctness-adjacent concern, not just a
> capacity one.

<!-- -->

> **Interview takeaway**
> "A job splits into stages at shuffle boundaries; each stage runs one task per
> partition, and tasks are scheduled onto executor cores. The driver only plans and
> collects results — data stays on executors. Tasks are retried on failure because
> each one is a deterministic function of a single partition."

---

## 7. Physical execution inside an executor

### What a task does

```text
  Task assigned (stage S, partition 37)
        ↓
  Read partition 37   (file split / shuffle blocks / cached block)
        ↓
  Process records     (filter → project → aggregate, fused; see Section 8)
        ↓
  Write output        (shuffle files for the next stage, OR final output, OR
                       a small result back to the driver)
```

The critical property: the task **streams** records. It pulls rows through the
operator pipeline one at a time (or one columnar batch at a time) rather than
materializing the whole partition. That is why a partition larger than the
executor heap can still be processed, and why memory pressure comes only from
operators that must buffer — sorts, hash aggregations, and shuffle writes — which
[spill](../../../90-reference/glossary.md#spill) to disk when they exceed budget.

### Slots, concurrency, and memory

An executor with **4 cores runs 4 tasks concurrently**, and those 4 tasks **share
the executor's 12 GB heap** (minus overhead and reserved memory). This has a direct
practical consequence: per-task memory is roughly executor memory divided by
cores. Fewer, larger partitions mean each task needs more memory at once — a common
cause of spill and OOM.

```text
  Executor (4 cores, 12 GB heap + 2 GB overhead)
  ┌───────────────────────────────────────────────┐
  │ task A │ task B │ task C │ task D              │  ← 4 concurrent tasks
  │        shared execution + storage memory        │
  └───────────────────────────────────────────────┘
  spill goes to executor-local disk when a buffer exceeds its budget
```

> **Interview takeaway**
> "A task reads one partition, streams records through its operator pipeline, and
> writes shuffle output or final output. An executor runs as many tasks
> concurrently as it has cores, and they share the executor's heap — so per-task
> memory is roughly heap ÷ cores, which is why oversized partitions spill."

---

## 8. Whole-stage code generation

### The problem it solves

The classic way to execute a query engine is the **Volcano/iterator model**: every
operator is an object with a `next()` method, and rows are pulled through a chain
of virtual calls. It is elegant and it is slow — for every row, you pay a virtual
function call per operator, plus the overhead of passing row objects around. The
CPU spends more time on interpretation machinery than on your predicate.

### What whole-stage code generation does

[Whole-stage code generation](../../../90-reference/glossary.md#whole-stage-code-generation)
(WSCG) **fuses an entire chain of operators within a stage into a single generated
Java method**, then compiles it at runtime. Instead of many operator objects
calling each other, you get one tight loop.

```text
  WITHOUT codegen (operator-at-a-time)     WITH whole-stage codegen (fused)
  Scan.next()                              generated method:
    → Filter.next()                          while (scan.hasNext()) {
      → Project.next()                          row = scan.next();
        → Aggregate.next()                      if (!(amount > 1000)) continue;
  (virtual call per operator per row)           agg.update(customer_id, amount);
                                              }
                                            (one loop, no per-operator calls)
```

The scan → filter → project → aggregate chain in the diagram above becomes one
compiled pipeline.

### Reading it in a plan

Operators inside a codegen group are prefixed with `*` and a group number:

```text
  *(1) HashAggregate(partial)      ← all three are fused into
  *(1) Project                        codegen group 1: one generated
  *(1) Filter (amount > 1000)         method executes the whole chain
  *(1) FileScan parquet ...
```

An operator **without** the `*` is not fused — worth noticing when you are chasing
CPU time.

### Why fusion stops

Fusion is limited by real boundaries:

- **Shuffle boundaries.** An `Exchange` ends a codegen group by definition — the
  pipeline must materialize output for the next stage. Codegen groups therefore
  never span stages.
- **Operators that must buffer** (some sorts, certain joins) break the pipeline
  into produce/consume halves.
- **Operators that don't support codegen**, including **Python UDFs**, which must
  serialize rows out to a Python worker and back. A Python UDF in the middle of a
  chain splits the fused pipeline and adds serialization per row — the main reason
  built-in functions outperform Python UDFs.
- Very large generated methods fall back to the interpreted path (the JVM will not
  JIT-compile huge methods), which is why extremely wide queries sometimes lose
  codegen.

> **Production Insight**
> If a stage is CPU-bound with modest shuffle, check the plan for missing `*`
> markers and for Python UDFs. Replacing a Python UDF with built-in expressions
> often restores fusion and delivers a large speedup with no cluster change.

<!-- -->

> **Interview takeaway**
> "Whole-stage code generation fuses the operators in a stage into a single
> generated and compiled Java method, replacing per-row virtual calls between
> operator objects with one tight loop. Fusion is bounded by shuffle boundaries and
> broken by operators like Python UDFs that can't be codegen'd."

---

## 9. Tungsten

### Tungsten is an initiative, not a component

[Tungsten](../../../90-reference/glossary.md#tungsten) is the umbrella name for a
set of changes aimed at making Spark **CPU- and memory-efficient**, on the premise
that modern Spark workloads are more often CPU/memory bound than I/O bound. There
is no single "Tungsten class" to point at.

Its pillars:

- **Binary data representation** — store rows in a compact binary format rather
  than as JVM objects (Section 10).
- **Explicit memory management** — manage execution memory directly (including
  off-heap) instead of leaving everything to the garbage collector, which avoids
  GC pauses on large working sets.
- **Cache-friendly data structures and algorithms** — hash maps and sorters that
  operate on binary data and respect CPU cache lines.
- **Code generation** — generate specialized JVM code instead of interpreting a
  generic operator tree (Section 8).

### How the pieces relate

```text
  Tungsten-style execution
          │
          ├──▶ efficient memory representation  ──▶  UnsafeRow (compact binary rows)
          │
          └──▶ efficient execution logic        ──▶  whole-stage code generation
                                                     (generated JVM code)
```

Two complementary axes: **how data is represented** and **how code runs over it**.

> **Interview takeaway**
> "Tungsten is a set of execution optimizations — compact binary rows, explicit
> memory management, cache-aware data structures, and code generation — aimed at
> making Spark CPU-efficient. It's an initiative, not a single component."

---

## 10. UnsafeRow

### What it is

[UnsafeRow](../../../90-reference/glossary.md#unsaferow) is Spark's **compact
binary representation of a row**: a single contiguous region of memory holding the
row's null bitmap, fixed-width fields, and variable-length data, accessed by
offset. It is the concrete implementation of
[InternalRow](../../../90-reference/glossary.md#internalrow), the interface Spark
uses for rows during execution.

### Why not ordinary JVM objects

Representing a row as JVM objects means one object per row plus one per field:

```text
  JVM-object representation             UnsafeRow representation
  Row ──▶ Long(id)                      [ null bitmap | id | amount | offset→name | "alice" ]
      ──▶ Double(amount)                 one contiguous byte region, fields by offset
      ──▶ String("alice") ──▶ char[]
  many objects, many headers/pointers    one object; no per-field headers
  → GC pressure, cache misses            → less memory, cache-friendly, no GC churn
```

For a billion rows, the object-per-field approach means billions of allocations,
huge GC pressure, and poor CPU cache behaviour. The compact layout means less
memory per row, predictable access, and dramatically less garbage.

### The relationship with serialization

Because an UnsafeRow is already a flat byte region, it can be **written to disk or
sent over the network essentially as-is** — no separate serialization step
converting objects into bytes. This is a large part of why shuffle and spill in
Spark SQL are cheaper than they would be with object-based rows, and why sorting
can compare binary prefixes without deserializing whole rows.

### The correction that matters

A common but **wrong** explanation:

```text
  ✗ WRONG:
  whole-stage codegen → creates Java objects → Tungsten replaces them with UnsafeRow
```

That implies a conversion step that does not exist. The accurate model:

```text
  ✓ CORRECT:
  UnsafeRow                = the compact internal representation of a row (data)
  Whole-stage codegen      = generated JVM code that executes the operator pipeline (logic)

  The generated code reads and writes UnsafeRows directly, by offset.
  They are two complementary parts of Tungsten, not a pipeline of one replacing the other.
```

Generated code operating directly on compact binary rows is precisely what removes
the object allocation — there is no "objects first, replaced later" phase.

> **Interview takeaway**
> "UnsafeRow is Spark's compact binary row format — one contiguous memory region
> accessed by offset — which cuts memory, GC pressure, and serialization cost.
> Whole-stage codegen is the generated JVM code that operates directly on those
> rows. They're complementary parts of Tungsten: one is the data representation,
> the other is the execution logic."

---

## 11. End-to-end execution

Now assemble everything with a realistic Iceberg query.

```python
df = spark.read.format("iceberg").load("db.orders")

result = (
    df
    .filter("amount > 1000")
    .select("customer_id", "amount")
    .groupBy("customer_id")
    .sum("amount")
)

result.write.format("iceberg").save("db.customer_totals")
```

### The full trace

```text
1. DataFrame API
     builds an unresolved logical plan; nothing runs.

2. Analysis
     resolve db.orders in the Iceberg catalog; bind customer_id#1, amount#2;
     resolve sum(); insert casts.  → resolved logical plan

3. Catalyst optimization
     push "amount > 1000" toward the scan (Iceberg can skip files via stats);
     prune to only customer_id and amount; simplify expressions.
                                        → optimized logical plan

4. Physical planning
     BatchScan iceberg (PushedFilters: [amount > 1000]; 2 columns)
     HashAggregate(partial)  ← pre-aggregate on the map side
     Exchange hashpartitioning(customer_id, 200)   ← required clustering
     HashAggregate(final)
     WriteToDataSource (Iceberg)         → physical plan

5. Execution begins at the ACTION (`.save(...)`) — the driver submits a job.

6. Stages (cut at the Exchange)
     Stage 0: BatchScan → Filter → Project → HashAggregate(partial) → shuffle write
     Stage 1: shuffle read → HashAggregate(final) → write Iceberg files

7. Tasks
     Stage 0: one task per input split (file-based partitioning)
     Stage 1: one task per shuffle partition (200, or fewer after AQE coalescing)

8. Executors
     each task runs a whole-stage-codegen'd pipeline over UnsafeRows,
     streaming records; partial aggregation buffers in memory (spills if needed)

9. Exchange / shuffle
     Stage 0 tasks write shuffle_*.data/.index to executor-local disk (blockmgr-*)
     Stage 1 tasks fetch their bucket from every Stage 0 task

10. Output
     Stage 1 tasks write Iceberg data files directly to object storage;
     the driver commits the Iceberg snapshot. The driver never sees the rows.
```

### Where the driver and executors each participate

| Phase | Driver | Executors |
| --- | --- | --- |
| Plan building, analysis, optimization, physical planning | **All of it** | Idle |
| Job/stage/task creation and scheduling | **All of it** | Idle |
| Reading data, filtering, aggregating, shuffling, writing | Coordinates only | **All of it** |
| Result | Receives only what the action returns (here: a commit, not rows) | Write output directly |

> **Interview takeaway**
> "Writing transformations builds a logical plan; the analyzer resolves it;
> Catalyst optimizes it; physical planning picks operators and inserts `Exchange`
> where distribution requirements aren't met. The action submits a job, which is
> cut into stages at the exchanges, one task per partition, executed on executors
> as codegen'd pipelines over UnsafeRows. The driver plans and coordinates; it
> never handles the data."

---

## 12. Production connection: reading the Spark UI and the BlockManager

### Mapping concepts to UI tabs

| Tab | What it shows | What you use it for |
| --- | --- | --- |
| **SQL / DataFrame** | The query's plan with per-operator metrics; `AdaptiveSparkPlan` | Find `Exchange` nodes, rows/bytes per operator, the *final* AQE plan |
| **Jobs** | One entry per action | Map an action to its stages |
| **Stages** | Per-stage task table: duration, shuffle read/write, spill | Find the expensive stage, detect stragglers and spill |
| **Executors** | Per-executor cores, memory, disk used, GC time, failures | Spot bad nodes, GC pressure, executor loss |
| **Storage** | **Cached/persisted** RDDs and tables with sizes | Confirm what is cached and how big — the cache-vs-shuffle question |

A practical four-click path during an incident: **SQL tab → the slow query → its
longest stage → sort tasks by duration**. Skew, spill, and oversized partitions all
reveal themselves faster there than in logs.

### Shuffle Write, Shuffle Read, and Spill

- **Shuffle Write** (map side) — bytes written to local disk for the next stage.
- **Shuffle Read** (reduce side) — bytes fetched. Should roughly match the
  upstream write.
- **Spill (memory / disk)** — a buffering operator exceeded its budget and wrote
  to disk. Spill is a *symptom of sizing*, not a separate feature: partitions too
  large, too many concurrent tasks per executor, or skew.

### The BlockManager file taxonomy

Both shuffle data and cached blocks live under `blockmgr-*` directories on
executor-local disk. **Do not assume every file there is cache.** The prefix tells
you what it is:

| Prefix | What it is | Created by | Shows in Storage tab | Lifetime |
| --- | --- | --- | --- | --- |
| `shuffle_*` | Shuffle map output (`.data` + `.index`) | An `Exchange` / shuffle | **No** | While the shuffle is referenced (served by the shuffle service) |
| `rdd_*` | Cached/persisted RDD or table blocks | `cache()`, `persist()`, disk-backed storage levels, and `localCheckpoint()` | **Yes** | Until `unpersist`, eviction, or app end |
| `temp_*` | Transient spill / temporary shuffle write buffers | Sort/aggregation spill, shuffle writers | No | Deleted when the task finishes |

The two chains, kept separate:

```text
  Physical Plan → Exchange → Shuffle → BlockManager → local disk    ⇒  shuffle_*
  cache / persist / localCheckpoint → RDD blocks → BlockManager     ⇒  rdd_*
```

Note the nuance that catches people: **`localCheckpoint()` writes `rdd_*` blocks to
executor-local disk**, so it looks like cache on disk — and, because it also
truncates lineage, losing that executor loses data that cannot be rebuilt. Reliable
`checkpoint()` writes to HDFS/S3 instead and does **not** consume executor-local
disk.

### Triage: which one is filling my disk?

```text
  node at high disk usage
        │
        ├─ Storage tab large?          → cache/persist (or localCheckpoint) → rdd_*
        │                                 action: unpersist, lighter storage level,
        │                                 or reliable checkpoint to S3
        │
        ├─ big Shuffle Write/Read?     → in-flight shuffle → shuffle_*
        │                                 action: reduce shuffled data (filters,
        │                                 pruning, pre-aggregation), spread bytes
        │
        ├─ big Spill columns?          → transient spill → temp_*
        │                                 action: right-size partitions / memory
        │
        └─ none of the above?          → check reliable checkpoint dirs, event logs,
                                          other apps sharing the node
```

With ~15 applications sharing 19 nodes, remember the disk is a **shared,
cluster-wide budget**: your job's healthy 40 GB shuffle plus fourteen others' can
push a node past its limit and into YARN-unhealthy, which then removes executors
and causes fetch failures for everyone.

> **Production Insight**
> Before changing any config, answer one question: *is this disk shuffle, cache, or
> spill?* The Storage tab answers "cache" definitively (shuffle never appears
> there). Getting this wrong sends you tuning `shuffle.partitions` when the real
> fix was an `unpersist`.

<!-- -->

> **Interview takeaway**
> "I read execution from the SQL tab's plan — `Exchange` nodes tell me the stage
> boundaries — then the Stages tab for shuffle read/write, task skew, and spill.
> On disk, `shuffle_*` is shuffle output, `rdd_*` is cache/persist (and
> `localCheckpoint`), and `temp_*` is spill. Only `rdd_*` shows in the Storage
> tab, which is how I attribute disk pressure correctly."

---

## Common misconceptions

| Claim | Why it is wrong |
| --- | --- |
| "Transformations execute as I write them." | They only build a logical plan; an action triggers execution. |
| "Catalyst processes the data." | Catalyst rewrites plan trees on the driver; it never touches rows. |
| "The logical plan and physical plan are the same thing." | Logical = what the query means; physical = which operators run it, with partitioning awareness. |
| "Whole-stage codegen creates Java objects that Tungsten replaces with UnsafeRow." | No such conversion step. UnsafeRow is the row *representation*; codegen is the generated *execution logic*; the generated code reads/writes UnsafeRows directly. |
| "Tungsten is a component you can point to." | It is an umbrella of optimizations: binary rows, memory management, cache-aware structures, codegen. |
| "Every file in `blockmgr-*` is cache." | `shuffle_*` = shuffle, `rdd_*` = cache/persist, `temp_*` = spill. |
| "Shuffle files appear in the Storage tab." | They never do; only cached/persisted blocks appear there. |
| "The driver processes the dataset." | The driver plans and schedules; only actions like `collect()` pull data to it. |
| "More partitions always means more parallelism." | Parallelism is capped by total cores; extra partitions just add waves and overhead. |
| "`localCheckpoint` is a cheap reliable checkpoint." | It writes `rdd_*` to executor-local disk and truncates lineage — losing that executor loses the data permanently. |
| "Each transformation re-reads the source." | Within a stage, operators are fused; the source is read once and streamed through the pipeline. |
| "`explain()` shows what will run." | With AQE it shows the *initial* plan; the UI shows the final one. |

---

## Production debugging checklist

Work top to bottom; stop when the evidence explains the symptom.

1. **Identify the action** that started the job (Jobs tab) — know what you are
   timing.
2. **Open the SQL tab** and read the plan bottom-up. Count `Exchange` nodes → that
   is your stage count and your cost centres.
3. **Check pushdown**: does the scan show `PushedFilters` and a pruned column list?
   If not, a UDF or non-pushable expression may be disabling it.
4. **Check whether the plan is the final plan** (`AdaptiveSparkPlan`,
   `isFinalPlan=true`), not the initial one.
5. **Find the expensive stage** (Stages tab, by duration).
6. **Compare max vs. median task duration** in that stage — a large ratio means
   skew, not an undersized cluster.
7. **Check Shuffle Write / Shuffle Read** volumes against what you expect from the
   data.
8. **Check Spill (memory/disk)** — if present, partitions or per-task memory are
   mis-sized.
9. **Check the Executors tab** for GC time, failed tasks, and lost executors.
10. **Check the Storage tab** — is anything cached, and how large? This is the
    definitive cache-vs-shuffle answer.
11. **Attribute disk** by prefix: `shuffle_*` / `rdd_*` / `temp_*`.
12. **Only then change something**, and change one thing at a time.

---

## Things to remember

- **Execution chain:** DataFrame API → logical plan → analysis → Catalyst → physical
  plan → stages → tasks → executors.
- Transformations are lazy; **actions** start jobs. One action = one job.
- The **analyzer** binds names/types and raises `AnalysisException`; **Catalyst**
  rewrites the plan; **physical planning** picks operators.
- Catalyst's big wins: **predicate pushdown**, **column pruning**, constant
  folding, filter combining.
- Physical operators declare **distribution/ordering requirements**; unmet
  requirements cause the planner to insert an **`Exchange`**.
- `Exchange` = redistribution = shuffle = **stage boundary**. Stages = shuffles + 1
  (linear plan).
- Aggregations are **two-phase**: partial before the shuffle, final after.
- **One task = one partition.** Concurrency = executors × cores (your cluster:
  ~40 slots at 10 × 4).
- The **driver never holds the dataset** — except what an action returns
  (`collect()` is the trap).
- **WSCG** = generated JVM code fusing a stage's operators; **UnsafeRow** = compact
  binary row format; **Tungsten** = the umbrella containing both. Codegen does *not*
  create objects that Tungsten later replaces.
- Codegen fusion stops at **shuffle boundaries** and at non-codegen operators like
  **Python UDFs**.
- Disk: **`shuffle_*`** = shuffle, **`rdd_*`** = cache/persist/localCheckpoint,
  **`temp_*`** = spill. Only `rdd_*` appears in the Storage tab.

---

## Top interview questions

**1. What is lazy evaluation, and why does Spark use it?**
**Strong answer:** Transformations don't execute; each returns a new DataFrame
wrapping a larger logical plan, and nothing runs until an action. Spark does this
so Catalyst can see the entire query before choosing how to run it — enabling
predicate pushdown, column pruning, and operator fusion that would be impossible if
each step ran eagerly.
**Testing:** Whether you understand laziness as an optimization enabler rather than
a quirk.

**2. What is a logical plan?**
**Strong answer:** A tree describing *what* the query computes — relations,
filters, projections, joins, aggregations — with no notion of partitioning or
algorithms. It starts unresolved (names only), becomes resolved after analysis, and
is then rewritten by the optimizer.
**Testing:** Whether you separate query semantics from execution mechanics.

**3. What is a physical plan?**
**Strong answer:** The executable version: concrete operators (`FileScan`,
`HashAggregate`, `Exchange`, `SortMergeJoin`) that are partitioning-aware and
produce an `RDD[InternalRow]`. It's where join and aggregation strategies are
chosen and where exchanges are inserted.
**Testing:** Whether you can read plans and connect them to runtime behaviour.

**4. What is Catalyst?**
**Strong answer:** Spark SQL's extensible query optimizer. It handles analysis
(resolution), rule-based logical optimization (pushdown, pruning, folding,
simplification), optional cost-based decisions from statistics, and physical
planning. It manipulates plan trees on the driver and never processes data.
**Testing:** Whether you know Catalyst's scope — and that it doesn't touch data.

**5. What's the difference between Catalyst optimization and physical planning?**
**Strong answer:** Logical optimization rewrites *what* is computed into an
equivalent cheaper form (same semantics, less work). Physical planning chooses
*how* to compute it — which algorithm implements each operator, and where data must
be redistributed. Optimization runs first because the chosen implementation depends
on how much data survives the rewrites.
**Testing:** Whether you understand the two-phase design instead of treating
"Catalyst" as one blob.

**6. What is `Exchange`?**
**Strong answer:** The physical operator that redistributes data across the
cluster. Spark inserts it when an operator's required partitioning (or ordering)
isn't already satisfied — for example a final aggregation requiring input clustered
by the grouping key. `Exchange hashpartitioning(...)` is a shuffle;
`BroadcastExchange` is a broadcast.
**Testing:** Whether you know shuffles are *derived from requirements*, not
arbitrary.

**7. Why does `Exchange` create a shuffle?**
**Strong answer:** Because rows for a given key are scattered across partitions and
must be brought together. Map tasks hash each row to a target partition and write
it into local shuffle files; reduce tasks then fetch their bucket from every map
task. Disk write + all-to-all network fetch + a barrier is what makes it expensive.
**Testing:** Whether you can describe shuffle mechanics physically, not just name
it.

**8. What's the relationship between stages, tasks, and partitions?**
**Strong answer:** A job is split into stages at shuffle boundaries; each stage
runs one task per partition of its input; tasks execute on executor cores.
Partitions determine task count, and actual concurrency is executors × cores — so
200 partitions on 40 slots run in about five waves.
**Testing:** Whether you can reason about parallelism concretely.

**9. Does the driver process the entire dataset?**
**Strong answer:** No. The driver builds and optimizes plans, creates jobs, stages,
and tasks, and schedules them; executors read and process data and write output
directly to storage. The driver only receives what an action returns — which is why
`collect()` on a big DataFrame OOMs it while `write` does not.
**Testing:** Whether you understand the driver/executor split and the `collect()`
trap.

**10. What is whole-stage code generation?**
**Strong answer:** Instead of executing a chain of operator objects with a virtual
`next()` call per operator per row, Spark generates a single Java method for the
whole fused chain in a stage and compiles it at runtime — collapsing the pipeline
into one tight loop. The `*(n)` markers in a plan show fused groups. Fusion is
bounded by shuffle boundaries and broken by operators like Python UDFs.
**Testing:** Whether you know why it's faster (removing interpretation overhead)
and what limits it.

**11. What is Tungsten?**
**Strong answer:** An umbrella of execution optimizations for CPU and memory
efficiency: compact binary row representation, explicit/off-heap memory management
to avoid GC pressure, cache-aware data structures, and code generation. It's an
initiative spanning several parts of the engine, not one component.
**Testing:** Whether you avoid treating Tungsten as a single magic class.

**12. What is UnsafeRow?**
**Strong answer:** Spark's compact binary row format — a contiguous memory region
with a null bitmap and fields accessed by offset — implementing the `InternalRow`
interface. It avoids one-object-per-field JVM overhead, cutting memory and GC, and
because it's already a flat byte region it can be written or shuffled with minimal
serialization.
**Testing:** Whether you understand data representation's effect on performance.

**13. How do whole-stage codegen and UnsafeRow relate?**
**Strong answer:** They're complementary. UnsafeRow is the *data representation*;
whole-stage codegen is the *generated execution logic*. The generated code reads and
writes UnsafeRows directly by offset. It is wrong to say codegen creates Java
objects that Tungsten then replaces with UnsafeRow — there is no such conversion
phase; avoiding those objects is the point.
**Testing:** Whether you have a precise mental model rather than a repeated myth.

**14. Why is DataFrame/Spark SQL execution more efficient than row-by-row Python
processing?** **Strong answer:** DataFrame operations are declarative, so Catalyst
can optimize the plan (pushdown, pruning) and the engine executes compiled JVM code
over compact binary rows, often on columnar batches. Row-by-row Python pays
interpreter overhead and, inside Spark, serialization across the JVM–Python
boundary per row. Python UDFs also break codegen fusion.
**Testing:** Whether you can justify built-ins over UDFs with mechanisms.

**15. Why can a simple `groupBy` create huge local disk usage?**
**Strong answer:** The final aggregation requires input clustered by the grouping
key, so Spark inserts an `Exchange`. Map tasks write shuffle files
(`shuffle_*.data`/`.index`) to executor-local disk before any data moves, and
buffering operators may additionally spill (`temp_*`). With high cardinality or
skew, that footprint can exceed the input size — and on a shared cluster it
competes with every other application's shuffle.
**Testing:** Whether you connect a plan operator to real disk consumption.

**16. Why can a Spark job have multiple stages?**
**Strong answer:** Because each shuffle forces a synchronization barrier: the
reduce side can't start until all map output exists. The DAG scheduler cuts a stage
at every `Exchange`, so a linear plan has shuffles + 1 stages. Everything between
boundaries is narrow work that pipelines within one stage.
**Testing:** Whether you can predict stage counts from code.

**17. What happens when an executor fails while tasks are running?**
**Strong answer:** Its running tasks are rescheduled on other executors and retried
(up to `spark.task.maxFailures`, default 4), since each task is a deterministic
function of one partition. Any shuffle output it held becomes unavailable unless
the external shuffle service still serves it — otherwise reduce tasks hit
`FetchFailedException` and the scheduler resubmits the missing map tasks of the
earlier stage. Cached `rdd_*` blocks on that executor are lost and recomputed from
lineage, except `localCheckpoint` data, which cannot be rebuilt.
**Testing:** Whether you understand fault tolerance across tasks, shuffle, and
cache.

**18. If a plan shows `Exchange` directly under a join, what does that tell you?**
**Strong answer:** The join requires both inputs clustered by the join key and the
children didn't already satisfy that, so Spark is shuffling to co-partition them.
That's a stage boundary and usually the dominant cost of the query. Whether it can
be avoided (broadcast, bucketing) is the next question — the subject of the joins
lesson.
**Testing:** Whether you read requirements-driven planning correctly.

---

## Production scenarios

**Scenario 1 — The plan shows `Exchange` above `SortMergeJoin`'s inputs.**
Spark is redistributing both sides by the join key so matching keys co-locate:
each side's map tasks hash rows into shuffle files, and the join stage reads the
co-partitioned, sorted data. Practically: expect two shuffles, a stage boundary,
significant `shuffle_*` on local disk, and the join stage to dominate runtime.
Whether you could avoid it (broadcast the small side, bucketing) is
[Lesson 4](04-spark-joins-and-shuffle-deep-dive.md).

**Scenario 2 — A stage has 200 tasks but one runs far longer than the rest.**
Open the Stages tab and compare max vs. median for Duration and Shuffle Read. If
one task reads vastly more, it's skew — one key's rows all hashed into one
partition, and a partition is processed by exactly one task on one core, so adding
executors won't help. Also check that task's spill; a huge partition often spills
heavily and concentrates disk on one node. Confirm whether AQE's skew handling
engaged in the final plan.

**Scenario 3 — An executor's BlockManager contains `shuffle_*` files.**
That is shuffle map output from an `Exchange` — normal and expected while a job
with a shuffle is running. It is **not** cache and will not appear in the Storage
tab. It persists while the shuffle is still referenced (served by the external
shuffle service so dynamic allocation can reclaim executors). Large volume is a
capacity question, not a bug — reduce shuffled data if it threatens the disk
budget.

**Scenario 4 — An executor's BlockManager contains `rdd_*` files.**
Those are cached/persisted RDD or table blocks from `cache()`/`persist()` with a
disk-backed storage level — or from `localCheckpoint()`. Cross-check the Storage
tab: it lists exactly what is cached and how large. If a job holds large persisted
RDDs it no longer needs, `unpersist()` frees the disk. Remember `localCheckpoint`
blocks also look like this but cannot be recomputed if the executor is lost,
because the lineage was truncated.

**Scenario 5 — A DataFrame has been cached. Where does the data live?**
On the **executors**, in their BlockManagers — in memory, on local disk, or both,
depending on the storage level. The driver receives none of it; it only tracks
block locations as metadata. Caching is lazy: the blocks materialize during the
first action that computes the DataFrame. A cached dataset also improves locality
on reuse (tasks can run PROCESS_LOCAL), and it is freed by `unpersist()`, by
eviction under memory pressure, or at application end.

---

## Exercises

1. Build a three-transformation DataFrame and call `df.explain(True)`. Identify the
   parsed, analyzed, optimized, and physical plans, and note exactly what changed
   between analyzed and optimized.
2. Take a query on a wide table using two columns with a selective filter. Confirm
   `PushedFilters` and the pruned column list in the scan. Then wrap the predicate
   in a Python UDF and observe pushdown disappear.
3. Write a `groupBy().sum()` and count the `Exchange` nodes; predict the stage count
   and verify in the Jobs/Stages tabs. Find the partial and final `HashAggregate`.
4. Find the `*(n)` codegen markers in a plan. Insert a Python UDF mid-chain and
   observe how the fused groups split.
5. Cache a DataFrame, run an action, then inspect the Storage tab and an executor's
   `blockmgr-*` directory. Identify `rdd_*` vs `shuffle_*`. Call `unpersist()` and
   confirm the change.

## Thought experiments

1. If Spark executed transformations eagerly, which Catalyst optimizations would
   become impossible, and what would the API have to look like instead?
2. Whole-stage codegen fuses operators within a stage. What would it take to fuse
   *across* a shuffle boundary, and why doesn't Spark do it?
3. You have 200 shuffle partitions and 40 task slots. Argue for and against raising
   the partition count to 1000, in terms of waves, memory per task, and spill.
4. Your cluster hosts 15 applications on 19 nodes with ~500 GB local disk each.
   Design a policy that keeps total concurrent shuffle + cache footprint within the
   disk budget. What would you measure, and what would you limit?

## Source references

Pinned to **Apache Spark 3.5.x** (kept short by design — the mental model matters
more than the code):

- `sql/catalyst/.../analysis/Analyzer.scala` — resolution rules.
- `sql/catalyst/.../optimizer/Optimizer.scala` — the logical rule batches
  (pushdown, pruning, folding).
- `sql/core/.../execution/SparkStrategies.scala` — logical → physical operator
  selection.
- `sql/core/.../execution/exchange/ShuffleExchangeExec.scala` — the shuffle
  `Exchange`.
- `sql/core/.../execution/WholeStageCodegenExec.scala` — codegen fusion.
- `sql/catalyst/.../expressions/UnsafeRow.java` — the binary row format.

## Key takeaways

- Transformations build a plan; **actions** execute it. Laziness exists so Catalyst
  can optimize the whole query.
- Analysis binds names and types; Catalyst rewrites the plan; physical planning
  chooses operators. **None of these touch data.**
- Physical operators' **distribution requirements** are what insert `Exchange` —
  and every `Exchange` is a shuffle and a stage boundary.
- Stages are cut at shuffles; **one task = one partition**; concurrency is
  executors × cores; the driver never holds the data.
- **Tungsten** = compact binary rows (**UnsafeRow**) + generated execution code
  (**whole-stage codegen**) + memory management. Codegen operates *directly* on
  UnsafeRows; there is no object-then-replace step.
- In the BlockManager, **`shuffle_*` ≠ `rdd_*` ≠ `temp_*`** — attribute disk
  pressure before you act on it.

## See also

- [Lesson 6 — EXPLAIN and physical plan reading](06-explain-and-physical-plan-reading.md)
  — how to read the physical operators this lesson produces.
- [Lesson 5 — Partitions, memory, dynamic allocation, and production debugging](05-partitions-memory-dynamic-allocation-and-production-debugging.md)
  — how plan shape becomes memory, capacity, and production diagnosis.
- [Lesson 4 — Spark joins and shuffle deep dive](04-spark-joins-and-shuffle-deep-dive.md)
  — join strategies, AQE, and skew, built on this foundation.
- [Lesson 2 — RDD execution engine internals](02-rdd-execution-engine-internals.md)
  — what happens below the physical plan.
- [Lesson 1 — Evolution of Spark APIs](01-evolution-of-spark-apis.md) — why the
  DataFrame API exists.
- [Module 1 — End-to-end execution](../module-01-spark-architecture/10-end-to-end-execution.md)
  and [Spark UI basics](../module-01-spark-architecture/11-spark-ui-basics.md).
- [Interview Companion — Spark SQL execution and Catalyst](../../02-interview-companion/module-02-apis-and-execution-internals/03-spark-sql-execution-and-catalyst.md).
- [Glossary](../../../90-reference/glossary.md).

## Terms introduced

- [Analyzer](../../../90-reference/glossary.md#analyzer)
- [Column pruning](../../../90-reference/glossary.md#column-pruning)
- [Predicate pushdown](../../../90-reference/glossary.md#predicate-pushdown)
