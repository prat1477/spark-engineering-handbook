---
title: "Lesson 2 — RDD execution engine internals"
description: How Spark actually executes a DataFrame query after Catalyst produces the physical plan — RDDs, partitions, dependencies, lineage, compute(), the iterator model, data locality, and stage creation.
status: draft
audience: advanced
tags: [module-2, rdd, execution, internals, dagscheduler, locality, stages, shuffle]
owner: "@spark-handbook/maintainers"
created: 2026-07-31
updated: 2026-07-31
---

# Lesson 2 — RDD execution engine internals

[Lesson 1](01-evolution-of-spark-apis.md) ended at the moment
[Catalyst](../../../90-reference/glossary.md#catalyst) finishes: the optimized
[physical plan](../../../90-reference/glossary.md#physical-plan) is ready, and
`SparkPlan.doExecute()` returns an `RDD[InternalRow]`. This lesson is about
**everything that happens next** — how that RDD becomes real work running on
executors. This is the layer where jobs succeed or fail in production, and where
staff-level interviews live.

## Overview

Most engineers can say "Spark builds a DAG and runs it." Far fewer can explain,
step by step, how a single `df.groupBy(...).count()` turns into stages, tasks,
iterators pulling rows through operators, bytes moving across a shuffle, and
partitions being recomputed after an executor dies.

This lesson closes that gap. It describes the **RDD execution engine** — the
runtime substrate underneath the DataFrame API. Everything here is
version-pinned to **Apache Spark 3.5.1** (the mechanisms are stable across
Spark 3.x). We deliberately stay below the API surface: the goal is to make you
reason about execution the way a Spark committer does.

Where we are in the pipeline:

```text
User Code → DataFrame → QueryExecution → Logical Plan → Catalyst
  → Physical Plan → SparkPlan.doExecute()
  ───────────────────────────────────────────────────────────────
  ↓  THIS LESSON STARTS HERE
  RDD[InternalRow] → DAGScheduler → TaskScheduler → Tasks → Executors
```

## Learning objectives

By the end of this lesson you can explain, from first principles:

- What an [RDD](../../../90-reference/glossary.md#rdd) actually *is* as an
  execution abstraction, and the five properties every RDD stores.
- How [partitions](../../../90-reference/glossary.md#partition) are created from
  Parquet, Delta, Kafka, and other RDDs, and how to size them.
- Why [narrow](../../../90-reference/glossary.md#narrow-dependency) dependencies
  pipeline and [wide](../../../90-reference/glossary.md#wide-dependency) ones force
  a [shuffle](../../../90-reference/glossary.md#shuffle).
- How [lineage](../../../90-reference/glossary.md#lineage) provides fault
  tolerance, and why `localCheckpoint` trades it away.
- What `compute(partition)` does and how it drives **iterator-based, pipelined**
  execution inside an executor.
- How [data locality](../../../90-reference/glossary.md#data-locality),
  preferred locations, and the
  [BlockManager](../../../90-reference/glossary.md#blockmanager) decide *where* a
  task runs.
- Exactly how the [DAG scheduler](../../../90-reference/glossary.md#dag-scheduler)
  creates stages, and how to predict stages and read the Spark UI DAG.

## A short recap (so we can move fast)

From Module 1 and Lesson 1, take these as given:

- The **driver** plans and schedules; **executors** execute.
- One [action](../../../90-reference/glossary.md#action) creates one
  [job](../../../90-reference/glossary.md#job); a job splits into
  [stages](../../../90-reference/glossary.md#stage); a stage runs as many
  [tasks](../../../90-reference/glossary.md#task) as there are partitions.
- A DataFrame is a *query*, not a table. After physical planning it is an
  `RDD[InternalRow]`.

Everything below explains the machinery those sentences hide.

---

## 1. RDD internals

### Why the RDD abstraction exists

Distributed execution needs a way to describe a computation that is
**partitioned** (splittable across machines), **deterministic** (recomputable),
and **fault-tolerant** (recoverable without replicating data everywhere). The
RDD is that description.

A crucial reframe for this lesson: **the RDD is not "the old API."** Yes, there
is a user-facing RDD API, and yes, DataFrames superseded it. But internally,
*every* DataFrame query still becomes an RDD. The RDD is Spark's **execution
abstraction** — the common runtime representation into which Catalyst compiles.
When you run `df.filter(...).groupBy(...).count()`, the thing the scheduler
actually runs is a graph of RDDs.

### What an RDD object actually stores

An RDD is metadata, not data. Concretely, `RDD.scala` defines five properties —
three abstract (every RDD must provide them) and two optional:

```text
                ┌─────────────────────────────────────────────┐
                │                  RDD object                  │
                ├─────────────────────────────────────────────┤
  (required)    │ 1. partitions()      → Array[Partition]      │  "how many splits"
  (required)    │ 2. dependencies()    → Seq[Dependency]       │  "who are my parents"
  (required)    │ 3. compute(part, ctx)→ Iterator[T]           │  "how to make one split"
  (optional)    │ 4. partitioner       → Option[Partitioner]   │  "how keys are placed"
  (optional)    │ 5. preferredLocations(part) → Seq[String]    │  "where the data prefers to run"
                ├─────────────────────────────────────────────┤
  (from context)│ storageLevel         → StorageLevel          │  "cache policy"
                └─────────────────────────────────────────────┘
```

- **Partitions** — the list of logical splits. `partitions.length` is the task
  count for any stage ending at this RDD.
- **Dependencies** — references to parent RDDs plus the *kind* of dependency
  (narrow or wide). This is the edge list of the lineage graph.
- **compute(partition, context)** — a function that returns an
  `Iterator` over the rows of *one* partition. This is the only place actual
  work happens.
- **Partitioner** — for key-value RDDs, the rule mapping a key to a partition
  index (e.g. `HashPartitioner`, `RangePartitioner`). `None` for unpartitioned
  data.
- **Preferred locations** — hostnames (or `executor_host_execId`) where a
  partition's input already lives, used to schedule the task near its data.
- **Storage level** — whether/where the RDD is cached (memory, disk, off-heap,
  replication). `NONE` unless you `persist`/`cache`.

### Why RDDs store metadata instead of data

If an RDD held its rows, Spark could not do three things it depends on:

1. **Lazy evaluation** — a chain of transformations is just a chain of small
   metadata objects until an action forces `compute()`.
2. **Fault tolerance without replication** — because an RDD knows *how* to
   rebuild any partition (its `compute()` plus its parents), a lost partition is
   recomputed rather than restored from a replica.
3. **Pipelining** — since data is produced on demand via iterators, narrow
   operators can be fused and streamed without materializing intermediates.

### Internal implementation

The base class (simplified from `org.apache.spark.rdd.RDD`):

```scala
abstract class RDD[T](
    @transient private var _sc: SparkContext,
    @transient private var deps: Seq[Dependency[_]]) extends Serializable {

  // The three that subclasses MUST implement:
  def compute(split: Partition, context: TaskContext): Iterator[T]
  protected def getPartitions: Array[Partition]
  protected def getDependencies: Seq[Dependency[_]] = deps

  // Optional overrides:
  protected def getPreferredLocations(split: Partition): Seq[String] = Nil
  @transient val partitioner: Option[Partitioner] = None

  // Public, cached wrappers around the above:
  final def partitions: Array[Partition] = { /* memoized getPartitions */ }
  final def dependencies: Seq[Dependency[_]] = { /* memoized getDependencies */ }
}
```

Two design points matter:

- The RDD holds a `@transient` reference to the `SparkContext`. It is **not**
  serialized to executors; only the pieces a task needs (the partition, the
  closure inside `compute`) are shipped.
- `partitions` and `dependencies` are **memoized** on the driver — computed once
  and reused when the scheduler walks the graph.

For a DataFrame query, the concrete RDD subclasses are generated by physical
operators. For example, a whole-stage-codegen stage produces a
`MapPartitionsRDD` whose `compute()` runs the generated Java function; a shuffle
read produces a `ShuffledRowRDD`.

### Execution flow

```text
action (e.g. count)
   │
   ▼
SparkContext.runJob(rdd, func)
   │           the driver walks rdd.dependencies backwards to build stages
   ▼
DAGScheduler → for each partition, create a Task
   │
   ▼
Executor.launchTask → task calls rdd.compute(partition)  ← work happens here
```

Nothing in the RDD graph runs until an action calls `runJob`. The scheduler then
uses `partitions` (how many tasks) and `dependencies` (where the stage
boundaries are) to build the physical execution.

### Lineage, fault tolerance, and laziness (in one picture)

These three are the *same mechanism* viewed from three angles:

```text
     val a = spark.read.parquet(...)   // HadoopFsRelation → FileScanRDD
     val b = a.filter(...)             // MapPartitionsRDD (narrow dep on a)
     val c = b.groupBy(k).count()      // ShuffledRowRDD (wide dep on b)

  lineage:   FileScanRDD ──narrow──▶ MapPartitionsRDD ──wide/shuffle──▶ ShuffledRowRDD
  laziness:  none of this runs until an action pulls on c
  recovery:  lose a partition of MapPartitionsRDD → recompute it from FileScanRDD
```

- **Lineage** is the dependency chain itself.
- **Lazy evaluation** means the chain is built but idle until an action.
- **Fault tolerance** is lineage *used in reverse*: recompute a lost partition
  from its parents. (Detailed in [§4](#4-rdd-lineage).)

### Spark source code perspective

- `core/src/main/scala/org/apache/spark/rdd/RDD.scala` — the abstract class and
  the five properties.
- `core/.../rdd/MapPartitionsRDD.scala` — the narrow-transformation workhorse.
- `sql/core/.../execution/ShuffledRowRDD.scala` — the RDD produced by a shuffle
  read in SQL execution.
- `core/.../Dependency.scala` — `NarrowDependency` vs. `ShuffleDependency`.

### Production implications

- The RDD graph is what the Spark UI's **DAG Visualization** draws. Reading it is
  reading the RDD dependencies.
- Because RDDs are metadata, building a huge chain of transformations is cheap;
  the cost is deferred to the action. A job that "hangs at `count()`" is usually
  doing all the deferred work at once.
- An RDD's `partitions.length` is a *decision you control* — it sets parallelism
  for every downstream narrow stage until the next shuffle.

### Common misconceptions

- "An RDD holds data." Only if cached. Otherwise it holds the *recipe* to produce
  data.
- "RDDs are legacy and unused." The user API is legacy for most work; the RDD is
  the live execution engine under every DataFrame.
- "DataFrames don't use RDDs." They compile to `RDD[InternalRow]` after physical
  planning.

### Interview angle

Expect: "What does an RDD actually store?" and "If RDDs don't hold data, how does
Spark recover from failures?" The strong answer names the five properties and
ties `compute` + `dependencies` to recomputation.

> **Production Insight**
> When someone says "just cache it to be safe," remember caching changes the
> `storageLevel` and adds memory pressure but does **not** change lineage — a lost
> cached partition is still recomputed from parents. Cache for reuse, not for
> correctness.

<!-- -->

> **Interview Insight**
> The sentence that signals depth: "An RDD is metadata — partitions,
> dependencies, and a `compute` function — not data. That is exactly why Spark can
> be lazy and fault-tolerant without replication."

### Summary

An RDD is Spark's execution abstraction: five properties (partitions,
dependencies, compute, and optionally partitioner and preferred locations) that
describe *how to build* a partitioned dataset. DataFrames compile to RDDs;
lineage, laziness, and fault tolerance all fall out of this design.

---

## 2. RDD partitions

### Why partitions exist

A partition is the **unit of parallelism and the unit of recovery**. Spark runs
one [task](../../../90-reference/glossary.md#task) per partition, and recomputes
one partition at a time on failure. Get partitioning wrong and nothing else you
tune matters: too few partitions starves cores; too many drowns the scheduler.

### Storage partition vs. execution partition

These are constantly confused, so pin them down:

```text
  STORAGE PARTITION                     EXECUTION PARTITION
  (on disk / in the table layout)       (in memory at runtime)
  ─────────────────────────────         ───────────────────────────
  a Parquet file / row group            a split processed by one task
  a Delta file under a partition dir    a slice of an RDD
  a Kafka topic-partition               one Spark task's input
  decided when data was WRITTEN         decided by Spark when data is READ/shuffled
```

The mapping between them is **not** one-to-one. Spark may pack many small files
into one execution partition, or split one large file into several. The rule
that never changes: **one execution partition = one task.**

### How partitions are created

**From Parquet (and other file scans).** Spark's `FileSourceScanExec` groups
files into partitions targeting `spark.sql.files.maxPartitionBytes`
(default 128 MiB), adding `spark.sql.files.openCostInBytes` (default 4 MiB) per
file to model per-file overhead. Roughly:

```text
  files (with sizes)                     execution partitions (~128 MiB each)
  ┌────┬────┬───┬───┬─────────┐          ┌───────────────┬───────────────┐
  │f1  │f2  │f3 │f4 │  f5(big) │   ───▶   │ f1+f2+f3+f4    │ f5 split A    │
  └────┴────┴───┴───┴─────────┘          ├───────────────┼───────────────┤
                                         │ f5 split B    │ f5 split C     │
                                         └───────────────┴───────────────┘
```

Splitting a single file only happens for splittable formats (Parquet/ORC are
splittable at row-group boundaries; a single gzip file is **not** splittable, so
it becomes one partition — a classic accidental bottleneck).

**From Delta.** Delta is Parquet plus a transaction log. The log lets Spark skip
files via data skipping and partition pruning, but the *surviving* files are
partitioned by the same `maxPartitionBytes` logic. Delta's `OPTIMIZE`
(bin-packing/compaction) exists precisely to fix small-file explosions that
would otherwise create millions of tiny partitions.

**From Kafka.** The Structured Streaming Kafka source maps **one Spark partition
per topic-partition** by default. Ten topic-partitions → ten tasks. You raise
read parallelism with `minPartitions` (Spark splits offset ranges), and you
scale the source by adding topic-partitions upstream.

**From an existing RDD.** Transformations inherit the parent's partition count
for narrow ops (`map`, `filter` keep the same number). `repartition(n)` creates
exactly `n` via a shuffle; `coalesce(n)` merges parents without a full shuffle.

### Partition flow through a job

```text
  read (128 MiB splits)     narrow ops keep count      shuffle repartitions
  ┌──────────────┐          ┌──────────────┐           ┌───────────────────┐
  │ 400 parts    │ filter   │ 400 parts    │ groupBy   │ 200 parts (default │
  │ (from files) │ ───────▶ │ (same)       │ ────────▶ │ spark.sql.shuffle. │
  └──────────────┘  narrow  └──────────────┘   wide    │ partitions)        │
                                                        └───────────────────┘
```

`spark.sql.shuffle.partitions` (default **200**) sets the post-shuffle partition
count for SQL/DataFrame operations — independent of the input partition count.

### Internal implementation

- `FilePartition` / `PartitionedFile` (SQL) describe file-scan splits.
- `Partition` (core) is just an index plus source-specific metadata.
- The scan operator's `getPartitions` does the bin-packing; the shuffle sets the
  child partition count from the partitioner.

### AQE partition coalescing

Without AQE, 200 shuffle partitions is a static guess: on 2 GiB of shuffle output
that is 10 MiB tasks (fine); on 20 GiB it is 100 MiB tasks (fine); on 50 MiB it
is 256 KiB tasks (wasteful scheduling). **Adaptive Query Execution** fixes this
at runtime:

```text
  planned (static)            after AQE coalescing (runtime, real sizes)
  200 tiny partitions   ───▶  8 right-sized partitions
  (256 KiB each)              (~64 MiB each)
```

AQE reads the actual shuffle map-output sizes and coalesces adjacent small
partitions toward `spark.sql.adaptive.advisoryPartitionSizeInBytes`
(default 64 MiB). It also splits skewed partitions (skew join handling). Keep
`spark.sql.adaptive.enabled=true` (default in Spark 3.2+).

### Production tuning advice

- Target **~128 MiB per input partition** and **tens to low-hundreds of MiB per
  shuffle partition**; let AQE coalesce.
- **Small files** are the #1 partition pathology: millions of 1 MiB files → the
  driver drowns in task bookkeeping. Compact (`OPTIMIZE`, `coalesce` before
  write) or raise `openCostInBytes`.
- **A few huge unsplittable files** (e.g. gzip CSV) → a handful of giant tasks.
  Re-encode to Parquet/Snappy.
- Don't hard-set `spark.sql.shuffle.partitions` to a big constant "for safety"
  with AQE on; you fight the optimizer.

### Common misconceptions

- "More partitions is always faster." Beyond a point, scheduler and shuffle
  overhead dominate.
- "One Parquet file = one partition." Splittable files can be split; many small
  files can be merged.
- "`spark.sql.shuffle.partitions` controls read parallelism." It controls
  *post-shuffle* parallelism only.

### Interview angle

"How does Spark decide the number of partitions when reading Parquet?" and
"repartition vs. coalesce?" are near-universal. Name `maxPartitionBytes`,
`openCostInBytes`, splittability, and the shuffle-vs-merge distinction.

> **Production Insight**
> The small-files problem usually starts upstream: a streaming job writing every
> micro-batch, or a `partitionBy` with high cardinality. Fix it at the writer
> (`coalesce`/compaction, fewer partition columns), not by throwing executors at
> the reader.

<!-- -->

> **Interview Insight**
> Distinguish storage vs. execution partitions unprompted. Saying "the on-disk
> layout and the runtime task count are decided at different times by different
> rules" instantly reads as senior.

### Summary

Partitions are the unit of parallelism and recovery. File scans bin-pack to
`maxPartitionBytes`; Kafka maps per topic-partition; shuffles produce
`spark.sql.shuffle.partitions` (200) unless AQE coalesces them at runtime. Size
partitions to ~128 MiB and treat small files as a writer-side bug.

---

## 3. Narrow vs. wide dependencies

### Why the distinction is the most important idea in Spark performance

Every dependency between a child RDD and its parents is either **narrow** or
**wide**, and that single bit decides whether data has to move across the
network. Stage boundaries, shuffles, skew, and most of your bill trace back to
this.

### The dependency graph

```text
  NARROW dependency                     WIDE dependency (shuffle)
  each parent partition feeds           each child partition pulls from
  at most one child partition           MANY parent partitions
  ─────────────────────────             ──────────────────────────
   P0 ─▶ C0                              P0 ─┐   ┌─▶ C0
   P1 ─▶ C1                              P1 ─┼─▶ │
   P2 ─▶ C2                              P2 ─┘   └─▶ C1
   (no data movement)                   (all-to-all: data moves)
```

- A **narrow dependency** (`NarrowDependency` / `OneToOneDependency`) means the
  child can be computed **locally** from its parent partition. Narrow ops chain
  together with no network.
- A **wide dependency** (`ShuffleDependency`) means producing a child partition
  requires reading from *many* parent partitions across the cluster — a
  [shuffle](../../../90-reference/glossary.md#shuffle).

### Classifying the common operations

| Operation | Dependency | Why |
| --- | --- | --- |
| `select`, `map`, `withColumn` | Narrow | row-local projection |
| `filter` | Narrow | row-local predicate |
| `union` | Narrow | concatenates partitions |
| `coalesce` (decrease) | Narrow | merges adjacent partitions, no full shuffle |
| `groupBy` / `groupByKey` | **Wide** | rows for a key must colocate |
| `reduceByKey` / `aggregate` | **Wide** | but pre-aggregates map-side first |
| `join` (non-copartitioned) | **Wide** | matching keys must meet |
| `join` (broadcast) | Narrow | small side shipped, no shuffle |
| `distinct` | **Wide** | global dedup needs colocation |
| `repartition` | **Wide** | full shuffle to new partitioning |
| `orderBy` / `sort` | **Wide** | range-partition + sort |

> Note `reduceByKey` is wide but cheaper than `groupByKey`: it combines values on
> the map side before shuffling, so far less data crosses the network. Preferring
> `reduceByKey`/built-in aggregations over `groupByKey` is a classic optimization.

### Why narrow transformations stay in one stage

Because a narrow child needs only its corresponding parent partition, Spark
**fuses** the whole narrow chain into a single task that streams rows through all
operators (see [§6](#6-iterator-execution-model)). No boundary is needed:

```text
  Stage 1 (one task per partition, all narrow, pipelined):
     read ─▶ filter ─▶ project ─▶ map ─▶ (write shuffle files)
     └────────── all fused; rows streamed one iterator ──────────┘
```

### Why wide transformations create shuffles (and stages)

A wide child partition cannot be built from one parent partition, so Spark must
**materialize** the parents' output, redistribute it by key, and only then
compute the child. That materialize-and-redistribute step is the shuffle, and it
*forces a stage boundary*:

```text
  Stage 1 (map side)          shuffle          Stage 2 (reduce side)
  read ─▶ filter ─▶ ▉ write   ═══════════▶     ▉ read ─▶ groupBy ─▶ count
  (partition by hash(key))    disk+network      (one partition per key-bucket)
```

### Execution flow across a boundary

```text
  DAGScheduler sees ShuffleDependency
      │  ends the parent stage as a ShuffleMapStage (writes map output files)
      ▼
  map tasks write shuffle blocks to local disk (indexed by reduce partition)
      │
      ▼
  reduce tasks fetch their blocks from every map output (network)
      │
      ▼
  child RDD.compute() reads the merged, re-partitioned iterator
```

### Spark source code perspective

- `core/.../Dependency.scala` — `NarrowDependency`, `OneToOneDependency`,
  `RangeDependency`, `ShuffleDependency`.
- `core/.../scheduler/DAGScheduler.scala` — `getShuffleDependencies` and stage
  creation (see [§8](#8-stage-creation)).
- `sql/core/.../exchange/ShuffleExchangeExec.scala` — the physical operator that
  *is* a shuffle in a DataFrame plan (look for `Exchange` in `explain`).

### Production implications

- **Count the `Exchange` nodes in `df.explain()`** — each is a shuffle, each is a
  stage boundary, each is a place skew and spill happen.
- Reduce shuffles by: broadcasting the small side of a join, pre-aggregating,
  bucketing co-partitioned tables, and avoiding needless `repartition`.
- A wide op on skewed keys is where one task runs for an hour while 199 finish in
  seconds.

### Common misconceptions

- "Every transformation creates a stage." Only wide ones do.
- "`join` always shuffles." Broadcast joins and bucketed joins do not.
- "`coalesce` and `repartition` are interchangeable." `coalesce` (decrease) is
  narrow; `repartition` is a wide full shuffle.

### Interview angle

"Which operations cause a shuffle, and why?" is the single most common Spark
performance question. The strong answer defines the dependency types first, then
classifies operations, then ties wide → shuffle → stage boundary → cost.

> **Production Insight**
> Before optimizing anything, run `explain("formatted")` and count `Exchange` and
> `Sort` nodes. Removing one unnecessary shuffle usually beats any executor-sizing
> change.

<!-- -->

> **Interview Insight**
> "Narrow = computable from one parent partition, so it pipelines in a stage; wide
> = needs many parent partitions, so it shuffles and ends a stage." Say that and
> you have answered half the performance questions in the interview.

### Summary

The narrow/wide distinction determines data movement. Narrow deps pipeline inside
a stage with no network; wide deps require a shuffle and force a stage boundary.
Optimization is largely the art of removing or shrinking wide dependencies.

---

## 4. RDD lineage

### Why lineage exists

Replicating every intermediate dataset (Hadoop's approach to reliability) is
expensive. Spark's insight: if you record *how* each partition was produced, you
can **recompute** any lost partition instead of storing copies. That recorded
recipe is lineage — and it is why Spark is both fast and fault-tolerant.

### Transformation graph vs. lineage graph

They are the same graph seen at two levels:

```text
  TRANSFORMATION GRAPH (what you wrote)      LINEAGE GRAPH (what Spark stores)
  read → filter → select → groupBy → count   FileScanRDD
                                              → MapPartitionsRDD (filter)
                                              → MapPartitionsRDD (select)
                                              → ShuffledRowRDD (groupBy)
                                              → MapPartitionsRDD (count)
```

Each RDD's `dependencies` are the edges. The driver holds this graph for the life
of the job (and beyond, for cached RDDs).

### Fault tolerance and partition recomputation

When an executor dies, the partitions it was computing (and any cached blocks it
held) are lost. Spark does **not** fail the job; it recomputes just the missing
partitions by replaying lineage from the last available point:

```text
  before failure:  FileScanRDD ─▶ filterRDD ─▶ [cached in exec-7] ─▶ groupBy
  exec-7 dies:     cached block for partition 12 is gone
  recovery:        recompute partition 12: FileScanRDD(12) ─▶ filter(12)
                   (only partition 12, only up to the cache point)
```

For **narrow** lineage, recomputation is cheap and local: rebuild one chain of
partitions. For **wide** lineage, it is more expensive: if a shuffle map output
is lost, the scheduler resubmits the missing map tasks of the parent
`ShuffleMapStage` (the shuffle files, not the whole job).

### Checkpoint vs. cache

Both save intermediate results, but for **different reasons**:

| | `cache` / `persist` | `checkpoint` |
| --- | --- | --- |
| Purpose | reuse (speed) | truncate lineage (reliability) |
| Storage | memory/disk on executors | reliable store (HDFS/S3/DBFS) |
| Lineage | **kept** (cache is a shortcut) | **cut** (new RDD reads the file) |
| Survives executor loss | no (recomputed) | yes (re-read from reliable store) |
| Blocking | lazy | eager (writes, then reads) |

Why cut lineage at all? Iterative jobs (graph algorithms, ML loops) build
lineage chains **thousands** of RDDs deep. That chain must be serialized and
shipped with every task, and a single failure late in the chain triggers a
massive recompute. `checkpoint` writes the data to reliable storage and starts a
fresh, short lineage from it.

```text
  without checkpoint (iteration 500):
    RDD0 ─▶ RDD1 ─▶ ... ─▶ RDD500   (500-deep lineage shipped every task; StackOverflow risk)

  with checkpoint at iteration 250:
    [checkpoint file] ─▶ RDD251 ─▶ ... ─▶ RDD500   (short lineage; failure recovers from file)
```

### `checkpoint` vs. `localCheckpoint`

- `rdd.checkpoint()` writes to a **reliable** store (`sc.setCheckpointDir(...)`
  on HDFS/S3/DBFS). Truncates lineage **and** survives executor loss.
- `rdd.localCheckpoint()` writes to the executor's **local disk / block manager**.
  It truncates lineage and is much faster — but the checkpoint data lives on
  executors, so **if that executor dies, the checkpoint is gone.**

### Why `localCheckpoint` loses fault tolerance

This is the trap. `localCheckpoint` cuts the lineage (so Spark *thinks* it can
recover by re-reading the checkpoint) **and** stores the only copy on an
executor's local disk. If that executor is lost, the data is gone *and the
lineage needed to rebuild it has been discarded*. The job fails outright.

```text
  reliable checkpoint:   lineage cut, data on S3        exec dies → re-read from S3 ✔
  localCheckpoint:       lineage cut, data on exec disk  exec dies → data gone,
                                                          lineage gone → JOB FAILS ✘
```

### Production example: executor loss during an iterative job

A GraphFrames/connected-components job on a spot-instance cluster loops 300 times.
Two failure modes:

- **No checkpointing:** at iteration 280, a spot node is reclaimed. Spark must
  recompute a 280-deep lineage for the lost partitions — minutes to hours, and it
  may cascade as more nodes churn.
- **`localCheckpoint` every 20 iterations "for speed":** a spot node reclaim
  loses a local checkpoint; because lineage was truncated, the job cannot rebuild
  and **fails**.
- **Correct:** `checkpoint()` to S3/DBFS every N iterations. Lineage stays short,
  and any node loss recovers by re-reading the checkpoint.

### Spark source code perspective

- `core/.../rdd/RDD.scala` — `checkpoint()`, `localCheckpoint()`,
  `computeOrReadCheckpoint`.
- `core/.../rdd/ReliableRDDCheckpointData.scala` vs.
  `LocalRDDCheckpointData.scala` — the two strategies.
- `core/.../scheduler/DAGScheduler.scala` — resubmitting lost
  `ShuffleMapStage` outputs on `FetchFailed`.

### Common misconceptions

- "Cache makes a job fault-tolerant." No — cache is a performance shortcut over
  lineage that is still there.
- "Checkpoint and cache are the same." Different purpose: reuse vs. lineage cut
  and durability.
- "`localCheckpoint` is just a faster checkpoint." It trades away fault tolerance.

### Interview angle

"How does Spark achieve fault tolerance without replication?" → lineage +
recomputation. Follow-ups probe checkpoint vs. cache and why `localCheckpoint` is
dangerous. These separate people who *use* Spark from people who *understand* it.

> **Production Insight**
> On spot/preemptible clusters, prefer reliable `checkpoint()` for long iterative
> jobs, and never use `localCheckpoint()` as a "cheap checkpoint" — a single node
> reclaim turns it into a job failure.

<!-- -->

> **Interview Insight**
> The killer line: "`localCheckpoint` truncates lineage *and* keeps the only copy
> on an executor — so losing that executor loses both the data and the ability to
> rebuild it."

### Summary

Lineage is the recorded chain of transformations; fault tolerance is lineage run
in reverse to recompute lost partitions. `cache` speeds reuse but keeps lineage;
`checkpoint` cuts lineage and persists durably; `localCheckpoint` cuts lineage but
stores locally, sacrificing fault tolerance.

---

## 5. compute(partition)

### Why `compute` exists

Every RDD must be able to produce any one of its partitions on demand. `compute`
is that contract: **given a partition and a task context, return an iterator over
the rows of that partition.** It is the single method where computation actually
happens; everything else is planning.

### Source RDDs vs. transformation RDDs

```text
  SOURCE RDD (e.g. FileScanRDD)          TRANSFORMATION RDD (e.g. MapPartitionsRDD)
  compute(p) reads bytes from storage    compute(p) calls parent.compute(p),
  and yields rows                        wraps that iterator with its function
  ── no parent ──                        ── delegates to parent, then transforms ──
```

- A **source** `compute` talks to the outside world (a Parquet reader, a Kafka
  consumer) and emits rows.
- A **transformation** `compute` does **not** re-read data; it calls its parent's
  `compute` for the *same* partition and layers its operation on the returned
  iterator.

### Recursive `compute` — the heart of execution

Because each transformation delegates to its parent, calling `compute` on the
final RDD triggers a **chain of `compute` calls** back to the source — but as
*iterators*, not as materialized collections:

```text
  finalRDD.compute(partition=5)
     └─ mapRDD.compute(5)
           └─ filterRDD.compute(5)
                 └─ fileScanRDD.compute(5)   ← reads file split 5, yields rows
                 ◀─ returns Iterator[row]
           ◀─ returns rows where predicate holds   (wraps parent iterator)
     ◀─ returns mapped rows                          (wraps again)
  ◀─ final iterator; the task pulls it to produce partition 5's output
```

The key insight: this recursion sets up a **pipeline of iterators**, one wrapping
the next. No stage-internal intermediate is ever fully materialized.

### Execution flow inside an executor

```text
  Executor receives Task for partition 5
     │ deserialize the RDD chain + closures
     ▼
  task.runTask() → rdd.iterator(partition 5, context)
     │ iterator() = read from cache if cached, else compute(), else checkpoint
     ▼
  compute() builds the nested iterator (recursion above)
     │
     ▼
  task PULLS rows from the top iterator, one at a time
     │  each pull propagates down: fileScan reads next row → filter → map
     ▼
  rows are written to shuffle files (map stage) or returned to driver (result stage)
```

`rdd.iterator()` (not `compute()` directly) is what tasks call: it checks the
storage level first (return cached block), then checkpoint, then falls through to
`compute`. That is how caching short-circuits the recursion.

### Internal implementation

```scala
// RDD.scala — what a task actually calls
final def iterator(split: Partition, context: TaskContext): Iterator[T] = {
  if (storageLevel != StorageLevel.NONE) {
    getOrCompute(split, context)          // cache path (via BlockManager)
  } else {
    computeOrReadCheckpoint(split, context) // checkpoint path, else compute()
  }
}

// MapPartitionsRDD.scala — a transformation delegates to its parent
override def compute(split: Partition, context: TaskContext): Iterator[U] =
  f(context, split.index, firstParent[T].iterator(split, context))
```

Notice `firstParent.iterator(...)` — the recursion goes through `iterator` (so
each level respects caching/checkpointing), not straight to `compute`.

### Spark source code perspective

- `RDD.iterator`, `RDD.getOrCompute`, `RDD.computeOrReadCheckpoint`.
- `MapPartitionsRDD.compute` — the canonical delegating transformation.
- For DataFrames, `WholeStageCodegenExec` generates a `compute` body that is one
  fused Java function over the whole narrow chain (Tungsten).

### Production implications

- Because narrow chains are one iterator pipeline, adding more narrow
  transformations is nearly free per row — the cost is the source read and any
  shuffle, not the number of `map`/`filter` steps.
- A slow UDF inside the chain slows *every* row pull; it sits directly in the hot
  iterator path.
- Caching converts the recursive recompute into a block read — valuable only when
  the RDD is reused.

### Common misconceptions

- "Each transformation reads the data again." No — only the source `compute`
  reads; transformations wrap the parent iterator.
- "`compute` returns a list." It returns an `Iterator`; nothing is materialized
  wholesale (see [§6](#6-iterator-execution-model)).
- "Caching changes `compute`." Caching changes `iterator` (the cache check),
  not the `compute` logic.

### Interview angle

"What happens when a task runs?" The staff answer walks the recursive
`iterator`/`compute` chain and explains iterator pipelining, then notes the
cache/checkpoint short-circuits in `iterator`.

> **Production Insight**
> If a stage is CPU-bound with no shuffle, the cost is almost always inside the
> per-row `compute` path — a UDF, regex, or JSON parse. Move it to a built-in
> expression so Tungsten codegen can fuse it into the stage.

<!-- -->

> **Interview Insight**
> Say "tasks call `iterator`, not `compute` directly — `iterator` checks cache and
> checkpoint first, then delegates to `compute`, which recursively pulls from
> parents." That one sentence covers execution, caching, and pipelining.

### Summary

`compute(partition)` returns an iterator over one partition. Source RDDs read;
transformation RDDs wrap their parent's iterator, so calling `compute` on the
final RDD builds a recursive iterator pipeline back to the source. Tasks call
`iterator`, which adds cache/checkpoint short-circuits on top of `compute`.

---

## 6. Iterator execution model

### Why Spark returns `Iterator[Row]` instead of `List[Row]`

A partition can be far larger than executor memory. If `compute` returned a
`List`, Spark would have to hold the whole partition in memory at once — and hold
a separate copy after every operator. Returning an `Iterator` means rows are
produced **one at a time, on demand**, so a 10 GiB partition streams through a
1 GiB executor.

```text
  LIST model (hypothetical)              ITERATOR model (real)
  read ALL rows  → List (10 GiB)         pull 1 row ─▶ filter ─▶ map ─▶ emit
  filter ALL     → List                  pull next  ─▶ filter ─▶ map ─▶ emit
  map ALL        → List                  ...
  (3 full copies in memory)              (one row in flight; O(1) memory)
```

### Streaming rows and operator pipelining

Because each operator is an iterator wrapping its parent, a narrow chain becomes
a **pull-based pipeline** (the classic "Volcano" model, plus codegen):

```text
  next() ─────────────────────────────────────────────┐
    map.next()                                          │
      └─ filter.next()                                  │  each next() pulls
           └─ scan.next()  ── reads one row ──────────▶ │  exactly one row
      ◀─ row (if predicate true, else pull again)       │  through the whole chain
    ◀─ mapped row ─────────────────────────────────────┘
```

One row moves end-to-end through all narrow operators before the next row is
read. This is why narrow transformations are essentially free in memory: there is
no intermediate collection.

### Memory efficiency

The iterator model gives Spark **O(1) memory per operator chain** for narrow
work. Memory pressure comes from the places that *must* buffer:

- **Sorts and aggregations** buffer rows (and spill to disk when they exceed
  their memory budget).
- **Shuffle writes/reads** buffer and spill.
- **Caching** materializes on purpose.

Everything else streams.

### Row-by-row vs. vectorized batch execution

The conceptual model is row-at-a-time, but modern Spark is faster than that
implies, for two reasons:

1. **Whole-stage code generation (Tungsten).** Instead of many `iterator.next()`
   virtual calls, Spark generates a single Java function for the whole narrow
   stage — effectively a tight `while` loop over rows with the operators inlined.
   The `*(n)` markers in `explain` show fused operators.
2. **Vectorized readers.** The Parquet/ORC readers and pandas UDFs (Arrow) work
   on **columnar batches** (`ColumnarBatch`, ~4096 rows) rather than one row at a
   time, which is far more CPU-cache- and SIMD-friendly.

```text
  logical view: row ─▶ filter ─▶ project ─▶ row      (easy to reason about)
  physical reality:
     vectorized scan → ColumnarBatch(4096 rows)
        → generated code loops over the batch, applying filter+project inline
        → emits rows/batches to the next stage boundary
```

So: reason about correctness row-by-row; know that execution is a generated loop
over columnar batches.

### Where Spark actually materializes data

Materialization (holding many rows at once) happens only at well-defined points:

```text
  pipeline (streamed)          MATERIALIZATION POINTS (buffer/spill)
  scan→filter→project ─────▶   ▉ shuffle write   (sort/serialize to disk)
                               ▉ sort / aggregate (buffer, spill if needed)
                               ▉ cache/persist    (store blocks)
                               ▉ collect to driver (whole result in driver mem)
```

Knowing these points tells you exactly where OOMs and spills come from — never
"the filter," always a sort, aggregation, shuffle, cache, or `collect`.

### Internal implementation

- `Iterator[InternalRow]` is the currency between operators
  (`SparkPlan.doExecute` returns `RDD[InternalRow]`).
- `WholeStageCodegenExec` fuses the chain; `BufferedRowIterator` is the generated
  base class.
- Columnar path: `ColumnarBatch`, `VectorizedParquetRecordReader`.

### Spark source code perspective

- `sql/core/.../execution/WholeStageCodegenExec.scala` — codegen fusion.
- `sql/core/.../execution/vectorized/` — columnar batch readers.
- `SparkPlan.doExecute` / `doExecuteColumnar` — the two execution paths.

### Production implications

- Prefer built-in expressions and vectorized sources; they keep execution in
  generated/columnar code. A Python UDF drops out of codegen and forces
  row-at-a-time serialization across the JVM–Python boundary.
- Spills (visible in the UI) mean a materialization point exceeded its memory
  budget — tune partition sizes or memory, or reduce the buffered data.

### Common misconceptions

- "Spark loads the whole dataset into memory." Only materialization points buffer;
  the rest streams.
- "Row-by-row means slow." Codegen + vectorization make it a tight loop over
  batches.
- "`filter` can OOM." Streaming ops don't; the sort/agg/shuffle/cache/`collect`
  around them can.

### Interview angle

"Why does `compute` return an iterator?" and "Where does Spark actually
materialize data?" test whether you understand memory behavior. Tie iterators →
pipelining → O(1) memory → named materialization points.

> **Production Insight**
> When you see disk spill in a stage, don't add executors first — the stage is
> buffering at a sort/aggregate/shuffle. Right-size partitions (smaller tasks
> spill less) or raise the relevant memory fraction.

<!-- -->

> **Interview Insight**
> "Rows stream through narrow operators as one iterator pipeline (O(1) memory);
> Spark only buffers at sorts, aggregations, shuffles, caches, and `collect`."
> That sentence answers a whole family of memory questions.

### Summary

Iterators let a partition larger than memory stream through a pipeline of
operators one row at a time (O(1) memory for narrow chains). Codegen and
vectorized batches make that pipeline fast. Data is materialized only at sorts,
aggregations, shuffles, caches, and `collect`.

---

## 7. Data locality

### Why locality exists

Moving computation to data is cheaper than moving data to computation. If a
partition's input already sits on a particular node (an HDFS block, a cached
block), running the task there avoids a network transfer. Spark bakes this
preference into scheduling via **preferred locations**.

### Preferred locations, the BlockManager, and driver metadata

```text
  DRIVER                                     EXECUTORS
  ┌───────────────────────────┐             ┌───────────────────────────┐
  │ BlockManagerMaster         │◀── heartbeat│ BlockManager (per executor)│
  │  - which blocks live where │   block map │  - stores cached RDD blocks│
  │ MapOutputTracker           │             │  - stores shuffle outputs  │
  │  - shuffle block locations │             │  - reports to master       │
  │ TaskScheduler uses these   │             └───────────────────────────┘
  │  to pick a locality level  │
  └───────────────────────────┘
```

- Each executor runs a **BlockManager** that stores cached RDD partitions and
  shuffle blocks, and reports what it holds to the driver's
  **BlockManagerMaster**.
- `preferredLocations(partition)` returns where a partition's input lives — for a
  file scan, the HDFS block hosts; for a cached RDD, the executors holding the
  cached blocks (from the block map); for a shuffle, tracked by
  `MapOutputTracker`.
- The **TaskScheduler** uses this metadata to place each task at the best
  available locality level.

### The locality levels

From best to worst:

```text
  PROCESS_LOCAL   data is in the SAME executor's memory (e.g. cached block)   ★ fastest
  NODE_LOCAL      data is on the SAME node (another executor, or local disk/HDFS)
  RACK_LOCAL      data is on the SAME rack (one network hop)
  ANY             data is anywhere; fetch it over the network                 ✘ slowest
```

(There is also `NO_PREF` for tasks with no preference.)

### Locality wait

When the ideal slot is busy, Spark faces a choice: **wait** for a local slot, or
**launch now** at a worse locality level. It waits up to
`spark.locality.wait` (default **3s**) per level before falling back:

```text
  want PROCESS_LOCAL, none free
     └─ wait up to 3s ─▶ still none? ─▶ try NODE_LOCAL
                                          └─ wait up to 3s ─▶ ... ─▶ ANY
```

This is a real tuning knob. On a fast network with idle cores, high locality
wait can leave cores idle while tasks wait for "perfect" placement; lowering
`spark.locality.wait` (even to `0`) can improve throughput. On slow networks or
with large partitions, keep it.

### How cache improves locality

Caching an RDD stores its blocks in executors' BlockManagers, which become the
partition's preferred locations. Subsequent stages that read the cache schedule
at **PROCESS_LOCAL** — the data is already in the executor's memory:

```text
  first pass:   scan from S3 (ANY/NODE_LOCAL) ─▶ cache blocks in executors
  reuse pass:   read cached blocks in-process (PROCESS_LOCAL) ── no re-read, no network
```

This is a second reason to cache (beyond skipping recomputation): it raises
locality for reuse.

### Production example: cache-driven locality in an iterative join

An ML feature pipeline joins a 2 GiB dimension table against many fact batches in
a loop. Cache the dimension table (`.cache().count()` to materialize once); every
subsequent iteration reads it PROCESS_LOCAL instead of re-scanning S3. The Spark
UI **Stages** page shows the locality column flip from `NODE_LOCAL/ANY` to
`PROCESS_LOCAL`, and stage times drop.

### Spark UI relevance

- **Stages → Tasks table → "Locality Level"** column shows the level each task
  actually got. A wall of `ANY` on a cached dataset means locality is being lost
  (executors died, or cache evicted).
- **Storage tab** shows cached RDD/table blocks and their executors — the source
  of PROCESS_LOCAL placement.

### Internal implementation

- `TaskSetManager` tracks pending tasks per locality level and enforces
  `spark.locality.wait`.
- `TaskLocality` enumerates the levels.
- `DAGScheduler.getPreferredLocs` resolves a partition's preferred locations from
  cache metadata, then the RDD's `preferredLocations`.

### Spark source code perspective

- `core/.../scheduler/TaskSetManager.scala` — locality-level scheduling and wait.
- `core/.../scheduler/TaskLocality.scala` — the enum.
- `core/.../storage/BlockManagerMaster.scala` /
  `MapOutputTracker.scala` — the location metadata.

### Common misconceptions

- "Locality doesn't matter in the cloud." It still decides in-memory
  (PROCESS_LOCAL) vs. network reads; caching + locality is a big win.
- "Spark always runs tasks where the data is." It *prefers* to, but falls back
  after `spark.locality.wait` — idle cores can sit waiting.
- "Cache only saves recomputation." It also upgrades locality to PROCESS_LOCAL.

### Interview angle

"What are the locality levels and what is locality wait?" and "How does caching
affect scheduling?" are common. Connect BlockManager metadata → preferred
locations → TaskScheduler → locality level → wait fallback.

> **Production Insight**
> If a cached dataset's tasks show mostly `ANY` locality, executors holding the
> cache were likely lost (spot reclaim) and blocks are being recomputed/refetched.
> Check the Storage tab and executor timeline before blaming the query.

<!-- -->

> **Interview Insight**
> Name the four levels in order and mention `spark.locality.wait` (3s default).
> The senior nuance: "on fast networks, high locality wait can waste idle cores;
> sometimes lowering it improves throughput."

### Summary

Spark schedules tasks near their data using preferred locations, resolved from
BlockManager and MapOutputTracker metadata on the driver. Locality levels run
PROCESS_LOCAL → NODE_LOCAL → RACK_LOCAL → ANY, with `spark.locality.wait` (3s)
before each fallback. Caching raises locality to PROCESS_LOCAL for reuse.

---

## 8. Stage creation

### Why stages exist

A stage is the largest chunk of work that can run **without a shuffle in the
middle** — a set of tasks, one per partition, that pipeline narrow operators.
Stages exist because shuffles force a synchronization barrier: the reduce side
cannot start until the map side has written its output. The
[DAG scheduler](../../../90-reference/glossary.md#dag-scheduler) cuts the job into
stages exactly at those barriers.

### Job, stage, task, partition (the hierarchy)

```text
  ACTION
    └─ JOB (1 per action)
         ├─ STAGE 0  (ShuffleMapStage: ends by writing shuffle output)
         │     ├─ Task 0 → partition 0
         │     ├─ Task 1 → partition 1
         │     └─ ...    (one task per partition)
         └─ STAGE 1  (ResultStage: computes the action's result)
               ├─ Task 0 → partition 0
               └─ ...
```

There are two stage types:

- **ShuffleMapStage** — produces shuffle output for a downstream stage (it "ends
  in" a shuffle write).
- **ResultStage** — the final stage that computes the action's result (returns to
  the driver or writes out).

### Exactly how stages are created

When an action calls `runJob`, the DAG scheduler works **backwards** from the
final RDD:

```text
  1. Start at the final RDD → create a ResultStage for it.
  2. Walk its dependencies:
       - narrow dep  → same stage (include the parent RDD, keep walking)
       - shuffle dep → stage BOUNDARY: create a ShuffleMapStage for the parent,
                       and record this as a parent stage.
  3. Recurse into each new ShuffleMapStage the same way.
  4. Submit stages in dependency order; a stage runs only after its parents'
     shuffle outputs are available.
```

So the number of stages = number of shuffles + 1 (one ResultStage plus one
ShuffleMapStage per shuffle), assuming a linear plan.

### Worked example: predicting stages from code

```python
df = spark.read.parquet("/data/events")     # scan
     .filter("country = 'IN'")               # narrow
     .withColumn("h", hour("ts"))            # narrow
     .groupBy("h").count()                   # WIDE (shuffle #1)
     .orderBy("count")                       # WIDE (shuffle #2)
df.write.parquet("/out")                     # action
```

Count the wide ops: `groupBy` (1) and `orderBy` (2) → **2 shuffles → 3 stages**:

```text
  STAGE 0 (ShuffleMapStage)   scan → filter → withColumn → partial agg → shuffle-write
        │  (shuffle by h)
  STAGE 1 (ShuffleMapStage)   shuffle-read → final count → shuffle-write
        │  (range-partition by count for the sort)
  STAGE 2 (ResultStage)       shuffle-read → sort → write parquet
```

The mental algorithm: **read the plan, count the `Exchange`/wide ops, add one.**
`reduceByKey`-style aggregations still shuffle but pre-aggregate on the map side
(note the "partial agg" in Stage 0).

### Multiple shuffles, multiple stages

Each additional wide operation adds a stage. A join of two shuffled inputs
creates a stage per shuffled side plus the join stage:

```text
  A ─ shuffle ─┐
               ├─▶ Sort-Merge Join ─▶ result
  B ─ shuffle ─┘

  Stages: [map A → shuffle] , [map B → shuffle] , [read both → join → result]
```

### Spark UI DAG interpretation

- The **Jobs** page lists one job per action; click a job to see its stages.
- The **DAG Visualization** draws boxes (stages) connected by shuffle edges. Each
  box is a pipelined narrow chain; each edge crossing boxes is a shuffle.
- The **SQL/DataFrame** tab shows the operator plan; `Exchange` nodes are the
  shuffles that became stage boundaries, with per-node rows/bytes/spill metrics.
- Skew shows up in the **Stages** page as a task whose duration/shuffle-read is
  far above the median.

```text
  Spark UI DAG (what you see)          how to read it
  ┌───────────┐  shuffle  ┌───────────┐
  │ Stage 0   │──────────▶│ Stage 1   │   each box = a stage (narrow chain)
  │ scan+agg  │           │ agg+sort  │   each arrow = a shuffle boundary
  └───────────┘           └───────────┘   #arrows + 1 = #stages
```

### Internal implementation

- `DAGScheduler.createResultStage` → `getOrCreateParentStages` →
  `getShuffleDependencies` (finds the *nearest* shuffle deps) →
  `getOrCreateShuffleMapStage`.
- Stages are submitted via `submitStage`, which recursively submits missing
  parent stages first.
- On `FetchFailed` (lost shuffle output), the scheduler resubmits the missing
  map tasks of the parent `ShuffleMapStage` — stage-level fault tolerance.

### Spark source code perspective

- `core/.../scheduler/DAGScheduler.scala` — the whole stage-creation algorithm.
- `core/.../scheduler/ShuffleMapStage.scala`,
  `ResultStage.scala` — the two stage types.
- `core/.../scheduler/ActiveJob.scala` — a running job's stage set.

### Production implications

- **Fewer stages ≈ cheaper job.** Every stage boundary is a shuffle: disk +
  network + a synchronization barrier. Removing a shuffle removes a stage.
- A stage that never starts is waiting on a parent stage's shuffle output (or a
  `FetchFailed` retry loop after executor loss).
- Long gaps between stages in the timeline usually mean shuffle write/fetch, not
  compute.

### Common misconceptions

- "Each transformation is a stage." Only shuffles create stage boundaries.
- "Stages run in parallel." Independent branches can, but a stage waits for its
  parent stages' shuffle output.
- "The number of stages is random." It is deterministic: shuffles + 1 for a
  linear plan.

### Interview angle

"Given this code, how many stages and why?" is a staple. Walk the plan, mark wide
ops, and count boundaries; then explain ShuffleMapStage vs. ResultStage and the
backward stage-creation walk.

> **Production Insight**
> `FetchFailedException` in the logs almost always means an executor holding
> shuffle output was lost. Spark recovers by recomputing that map stage's missing
> partitions — but repeated fetch failures (spot churn, OOM kills) can cause stage
> retries that dominate runtime. Stabilize executors before tuning the query.

<!-- -->

> **Interview Insight**
> "Stages are created by the DAG scheduler walking the RDD dependencies backward;
> a shuffle dependency ends a ShuffleMapStage, the final RDD is a ResultStage, so
> #stages = #shuffles + 1 for a linear plan." That is the complete answer.

### Summary

The DAG scheduler creates stages by walking the RDD graph backward and cutting at
shuffle dependencies. ShuffleMapStages produce shuffle output; the ResultStage
computes the action. You can predict stages by counting wide operations and
reading the Spark UI DAG, where boxes are stages and arrows are shuffles.

---

## Putting it together: one query, end to end

A single production query, traced through everything above:

```python
orders = spark.read.format("delta").load("/lake/orders")   # Delta scan
big = orders.filter("amount > 0")                            # narrow
by_cust = big.groupBy("customer_id").sum("amount")           # WIDE
result = by_cust.join(broadcast(dim_customers), "customer_id")  # narrow (broadcast)
result.write.format("delta").save("/lake/cust_totals")       # action
```

```text
  ┌──────────────────────────────────────────────────────────────────────┐
  │ 1. Delta scan → files bin-packed to ~128 MiB partitions (§2)          │
  │ 2. filter is narrow → fused into the scan stage, streamed (§3, §6)     │
  │ 3. groupBy is WIDE → ShuffleMapStage ends here; map-side partial agg   │
  │    writes shuffle files partitioned by hash(customer_id) (§3, §8)      │
  │ 4. AQE reads real shuffle sizes → coalesces to right-sized parts (§2)  │
  │ 5. reduce stage reads shuffle, finishes the sum (compute recursion §5) │
  │ 6. broadcast join is NARROW → dim shipped to executors, no shuffle (§3)│
  │ 7. tasks run PROCESS_LOCAL where possible; locality wait applies (§7)  │
  │ 8. ResultStage writes Delta files; lineage enables recompute on loss(§4)│
  └──────────────────────────────────────────────────────────────────────┘
  Stages: scan+filter+partialAgg → finalAgg+join → write   (1 shuffle → 2 stages*)
  (* broadcast join adds no shuffle; the write is part of the final stage)
```

That trace is the whole lesson in one query: partitions from Delta, a narrow
pipeline, one wide dependency creating one shuffle and one stage boundary, AQE
coalescing, iterator/recursion execution, locality-aware placement, and lineage
standing by for recovery.

---

## 10 senior Spark interview questions

**1. What does an RDD actually store, and why not the data itself?**
It stores five properties — partitions, dependencies, `compute`, and optionally a
partitioner and preferred locations — plus a storage level. It holds *metadata,
not data*, so Spark can be lazy (a chain of cheap objects until an action),
fault-tolerant without replication (recompute lost partitions from lineage), and
memory-efficient (iterator pipelining). *Why it matters:* it shows you see the RDD
as an execution abstraction, not a container.

**2. Walk me through what happens inside an executor when a task runs.**
The task deserializes the RDD chain and calls `rdd.iterator(partition)`, which
checks the storage level (return cached block), then checkpoint, then falls
through to `compute`. `compute` recursively calls the parent's `iterator`,
building a nested iterator pipeline down to the source. The task then *pulls* rows
from the top iterator; each pull streams one row through all narrow operators,
and output is written to shuffle files (map stage) or returned (result stage).
*Why:* it distinguishes `iterator` from `compute` and explains pipelining.

**3. Which operations cause a shuffle, and why?**
Wide dependencies: `groupBy`, `distinct`, `join` on non-copartitioned data,
`repartition`, `orderBy`, and key aggregations. They shuffle because a child
partition needs rows from many parent partitions, so data must be redistributed
by key across the network. Narrow ops (`map`, `filter`, `select`, `union`,
`coalesce`-down, broadcast join) do not. *Why:* it tests the single most important
performance concept and the narrow/wide definition behind it.

**4. How many stages does `read → filter → groupBy → orderBy → write` create?**
Three. Two wide ops (`groupBy`, `orderBy`) create two shuffles, and the number of
stages equals the number of shuffles plus one for a linear plan. Stage 0
scans/filters/partial-aggregates and
writes shuffle output; Stage 1 finishes the aggregation and shuffles for the
sort; Stage 2 sorts and writes. *Why:* predicting stages from code is a staff-level
signal.

**5. How does Spark achieve fault tolerance without replicating data?**
Through lineage: each RDD records how to compute its partitions from its parents.
On executor loss, Spark recomputes only the lost partitions by replaying lineage;
for lost shuffle output it resubmits the missing map tasks of the parent
ShuffleMapStage. No data replication is required. *Why:* it's the core reliability
mechanism and leads naturally into checkpoint/cache.

**6. Cache vs. checkpoint vs. localCheckpoint — when and why?**
`cache/persist` stores blocks on executors for *reuse* but **keeps lineage** (a
lost block is recomputed). `checkpoint` writes to *reliable* storage and **cuts
lineage** — for long iterative jobs where the lineage chain is huge and a late
failure would trigger massive recompute. `localCheckpoint` cuts lineage but stores
on executor-local disk, so losing that executor loses both the data and the
lineage to rebuild it → the job fails. *Why:* the `localCheckpoint` trap is a
favorite discriminator.

**7. Why does `compute` return an iterator, and where does Spark materialize
data?** An iterator lets a partition larger than memory stream one row at a time
through the operator pipeline (O(1) memory for narrow chains). Spark only
materializes at sorts, aggregations, shuffle write/read, cache, and `collect` —
which is exactly where spills and driver OOMs come from. *Why:* it explains Spark's
memory behavior precisely.

**8. What are the data locality levels, and what is locality wait?**
PROCESS_LOCAL (same executor memory), NODE_LOCAL (same node), RACK_LOCAL (same
rack), ANY (anywhere). The TaskScheduler prefers the best level using BlockManager
and MapOutputTracker metadata; if the ideal slot is busy it waits up to
`spark.locality.wait` (3s default) per level before falling back. On fast networks
with idle cores, high locality wait can waste capacity. *Why:* it connects
scheduling to caching and network cost.

**9. How does Spark decide the number of partitions when reading Parquet, and how
does that differ from after a `groupBy`?** File scans bin-pack files toward
`spark.sql.files.maxPartitionBytes` (128 MiB), charging `openCostInBytes` per
file, splitting large splittable files and merging small ones. After a shuffle,
the count is `spark.sql.shuffle.partitions` (200) unless AQE coalesces small
partitions toward the advisory size (64 MiB) at runtime. *Why:* it separates
storage from execution partitions and shows tuning fluency.

**10. You see `FetchFailedException` and the job slows to a crawl. What's
happening and what do you do?** An executor holding shuffle map output was lost
(often spot reclaim or an OOM kill). Reduce tasks can't fetch their blocks, so the
DAG scheduler resubmits the missing map tasks of the parent ShuffleMapStage;
repeated failures cause stage retries that dominate runtime. Fixes: stabilize
executors (memory, fewer spot interruptions, `spark.stage.maxConsecutiveAttempts`),
reduce shuffle size/skew, and enable external shuffle service so shuffle files
survive executor loss. *Why:* it ties lineage, stages, shuffle, and ops together —
a true staff-level synthesis.

---

## Revision notes

- **RDD = 5 properties:** partitions, dependencies, `compute`, (partitioner),
  (preferred locations) + storage level. Metadata, not data.
- **One partition = one task.** Storage partitions ≠ execution partitions.
- **Narrow** = one parent partition → pipelines in a stage. **Wide** = many parent
  partitions → shuffle → stage boundary.
- **#stages = #shuffles + 1** (linear plan). ShuffleMapStage writes shuffle;
  ResultStage computes the action.
- **Lineage** = recompute recipe → fault tolerance. **cache** keeps lineage;
  **checkpoint** cuts it durably; **localCheckpoint** cuts it *and* risks the data.
- **`iterator` → cache/checkpoint check → `compute` → recurse to parents.**
- **Iterators stream** (O(1) memory); materialize only at sort/agg/shuffle/cache/
  `collect`. Codegen + vectorized batches make it fast.
- **Locality:** PROCESS_LOCAL → NODE_LOCAL → RACK_LOCAL → ANY, `spark.locality.wait`
  = 3s. Cache raises locality.

## Exercises

1. Take a query with two joins and a `groupBy`. Without running it, predict the
   number of shuffles and stages, then verify with `df.explain("formatted")` and
   the Spark UI DAG.
2. Read a folder of many small Parquet files and inspect the input partition
   count. Change `spark.sql.files.maxPartitionBytes` and observe the effect.
   Then compact with `coalesce` before writing and compare.
3. Write an iterative job (e.g. repeatedly join and filter). Run it three ways —
   no checkpoint, `localCheckpoint`, reliable `checkpoint` — and compare lineage
   depth (`toDebugString`) and recovery behavior when you kill an executor.
4. Cache a reused DataFrame and confirm, in the Stages tab, that its reuse tasks
   run at PROCESS_LOCAL. Then lower `spark.locality.wait` to `0` and observe task
   placement and stage time.
5. Force a skewed `groupBy` (one hot key), find the straggler task in the UI, then
   enable AQE skew join handling / salt the key and compare stage time.

## Thought experiments

1. If `compute` returned `List[Row]` instead of `Iterator[Row]`, which parts of
   Spark would break or need redesign? (Consider memory, pipelining, and spill.)
2. Suppose executors never failed. Which mechanisms in this lesson could be
   simplified or removed — and what would you lose by removing lineage anyway?
3. AQE re-optimizes using runtime shuffle statistics. What *other* runtime signals
   (skew, cache hit rate, locality) could a future optimizer act on, and where in
   this pipeline would it intervene?
4. Design a checkpoint strategy for a 1000-iteration job on a 90%-spot cluster.
   How often do you checkpoint, to where, and how do you bound worst-case
   recompute after a mass spot reclaim?

## Source references

Pinned to **Apache Spark 3.5.1**:

- `core/src/main/scala/org/apache/spark/rdd/RDD.scala` — the five properties,
  `iterator`, `compute`, `checkpoint`, `localCheckpoint`.
- `core/.../rdd/MapPartitionsRDD.scala` — delegating narrow transformation.
- `core/.../Dependency.scala` — `NarrowDependency`, `ShuffleDependency`.
- `core/.../scheduler/DAGScheduler.scala` — stage creation, `getShuffleDependencies`,
  `FetchFailed` recovery.
- `core/.../scheduler/{ShuffleMapStage,ResultStage,TaskSetManager}.scala` — stage
  types and locality scheduling.
- `core/.../scheduler/TaskLocality.scala` — the locality levels.
- `core/.../storage/BlockManager.scala`, `BlockManagerMaster.scala`,
  `MapOutputTracker.scala` — block/shuffle location metadata.
- `sql/core/.../execution/WholeStageCodegenExec.scala`,
  `ShuffledRowRDD.scala`, `DataSourceScanExec.scala` — the SQL execution path.

## Key takeaways

- The RDD is Spark's execution engine, not a legacy API: DataFrames run as RDDs
  of rows.
- Execution is a recursive, iterator-based pull pipeline; narrow chains stream
  with O(1) memory, and codegen/vectorization make them fast.
- The narrow/wide distinction drives shuffles, stages, and cost; #stages =
  #shuffles + 1.
- Lineage gives fault tolerance by recomputation; choose cache/checkpoint/
  localCheckpoint deliberately, and never use `localCheckpoint` as a "cheap
  checkpoint" on unreliable clusters.
- Scheduling is locality-aware via BlockManager metadata; caching raises locality.
- Reading the Spark UI DAG is reading the RDD dependency graph.

## See also

- [Lesson 1 — Evolution of Spark APIs](01-evolution-of-spark-apis.md) — how
  Catalyst produces the physical plan that this lesson executes.
- [Module 1 — DAG scheduler](../module-01-spark-architecture/08-dag-scheduler.md)
  and [Task scheduler](../module-01-spark-architecture/09-task-scheduler.md).
- [Interview Companion — RDD execution engine internals](../../02-interview-companion/module-02-apis-and-execution-internals/02-rdd-execution-engine-internals.md)
  — the compressed revision view of this chapter.
- [Glossary](../../../90-reference/glossary.md).

## Terms introduced

- [BlockManager](../../../90-reference/glossary.md#blockmanager)
- [Checkpointing](../../../90-reference/glossary.md#checkpointing)
- [compute()](../../../90-reference/glossary.md#compute)
- [Data locality](../../../90-reference/glossary.md#data-locality)
- [Partitioner](../../../90-reference/glossary.md#partitioner)
- [Preferred locations](../../../90-reference/glossary.md#preferred-locations)
- [ResultStage](../../../90-reference/glossary.md#resultstage)
- [ShuffleMapStage](../../../90-reference/glossary.md#shufflemapstage)
- [Storage level](../../../90-reference/glossary.md#storage-level)
