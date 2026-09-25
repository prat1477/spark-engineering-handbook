---
title: Glossary
description: Canonical, single-source definitions for terms used across the handbook.
status: living
audience: all
tags: [glossary, reference]
owner: "@spark-handbook/maintainers"
created: 2026-07-09
updated: 2026-09-25
---

# Glossary

This is the **single source of truth** for terminology. Define each term once,
here, and link to it from content pages instead of redefining it. See the
[glossary guide](../../standards/glossary-guide.md) for how to add and link
terms.

## How to use

- Every term has a stable anchor derived from its heading (e.g. `#driver`).
- Link to a term with a relative path and anchor, for example:
  `[driver](../90-reference/glossary.md#driver)`.
- Keep definitions short (1–3 sentences). Deep explanations belong on content
  pages, which then link back here.

## Conventions

Each entry uses this shape:

```markdown
### Term
> One- to three-sentence definition.

**See also:** [Related Term](#related-term) · [Deep dive](../books/01-engineering-mastery/index.md)
```

---

## Terms

### Action

> An operation that triggers execution of the logical plan and returns a result
> to the driver or writes it out (for example, `count()` or `write`). Actions are
> what make Spark's [lazy evaluation](#lazy-evaluation) actually run.

**See also:** [Transformation](#transformation) · [Job](#job) · [Deep dive](../books/01-engineering-mastery/module-01-spark-architecture/05-lazy-evaluation.md)

### Adaptive Query Execution (AQE)

> A Spark feature that re-optimizes a query at runtime using actual statistics
> gathered during execution — for example coalescing shuffle partitions,
> switching join strategies, and splitting skewed partitions.

**See also:** [Catalyst](#catalyst) · [Shuffle](#shuffle) · [Data skew](#data-skew) · [Deep dive](../books/01-engineering-mastery/module-02-apis-and-execution-internals/01-evolution-of-spark-apis.md)

### Analyzer

> The [Catalyst](#catalyst) phase that turns an *unresolved*
> [logical plan](#logical-plan) into a resolved one: it looks up tables in the
> catalog, binds column names to typed attribute ids, resolves functions, and
> inserts casts. `AnalysisException` originates here, before any cluster work.

**See also:** [Catalyst](#catalyst) · [Logical plan](#logical-plan) · [Deep dive](../books/01-engineering-mastery/module-02-apis-and-execution-internals/03-spark-sql-execution-and-catalyst.md)

### AQEShuffleRead

> The [AQE](#adaptive-query-execution-aqe) physical operator that reads already
> written [shuffle](#shuffle) output using runtime partition specifications —
> coalesced small partitions or split skewed ones. It changes how shuffle files
> are *consumed*, not a guarantee that Spark rewrote those files.

**See also:** [Adaptive Query Execution (AQE)](#adaptive-query-execution-aqe) · [Exchange](#exchange) · [Deep dive](../books/01-engineering-mastery/module-02-apis-and-execution-internals/06-explain-and-physical-plan-reading.md)

### BlockManager

> The per-[executor](#executor) service that stores cached [RDD](#rdd) blocks and
> [shuffle](#shuffle) output and reports their locations to the driver's
> BlockManagerMaster. That location metadata is what lets the scheduler place
> tasks with [data locality](#data-locality).

**See also:** [Data locality](#data-locality) · [Storage level](#storage-level) · [Deep dive](../books/01-engineering-mastery/module-02-apis-and-execution-internals/02-rdd-execution-engine-internals.md)

### Broadcast join

> A join strategy in which the small side is copied in full to every
> [executor](#executor) so the large side is joined locally without a
> [shuffle](#shuffle). Chosen automatically below
> `spark.sql.autoBroadcastJoinThreshold` (default 10 MiB), or forced with a
> `broadcast()` hint.

**See also:** [Shuffle](#shuffle) · [Bucketing](#bucketing) · [Deep dive](../books/01-engineering-mastery/module-02-apis-and-execution-internals/01-evolution-of-spark-apis.md)

### Broadcast nested loop join

> The fallback join strategy for conditions that are not equi-joins (or for tiny
> inputs): Spark broadcasts one side and compares every pair of rows — an O(n·m)
> operation. Acceptable for very small inputs, catastrophic on large ones.

**See also:** [Broadcast join](#broadcast-join) · [Sort merge join](#sort-merge-join) · [Deep dive](../books/01-engineering-mastery/module-02-apis-and-execution-internals/04-spark-joins-and-shuffle-deep-dive.md)

### Bucketing

> A physical layout that pre-partitions a table on disk by a column into a fixed
> number of buckets. Two tables bucketed the same way on the join key are
> co-partitioned, letting a join skip the [shuffle](#shuffle).

**See also:** [Shuffle](#shuffle) · [Broadcast join](#broadcast-join) · [Deep dive](../books/01-engineering-mastery/module-02-apis-and-execution-internals/01-evolution-of-spark-apis.md)

### Catalyst

> Spark's query optimizer. It turns a logical plan into an optimized physical
> plan before execution is scheduled. Catalyst plans and optimizes; it never
> touches the data itself.

**See also:** [DAG scheduler](#dag-scheduler) · [DataFrame](#dataframe) · [Deep dive](../books/01-engineering-mastery/module-01-spark-architecture/10-end-to-end-execution.md)

### Checkpointing

> Saving an [RDD](#rdd)/DataFrame to storage and cutting its [lineage](#lineage).
> Reliable `checkpoint` writes to durable storage (HDFS/S3) and survives executor
> loss; `localCheckpoint` writes to executor-local disk (faster, but forfeits
> fault tolerance if that executor is lost).

**See also:** [Lineage](#lineage) · [Storage level](#storage-level) · [Deep dive](../books/01-engineering-mastery/module-02-apis-and-execution-internals/02-rdd-execution-engine-internals.md)

### Column pruning

> A [Catalyst](#catalyst) optimization (also called projection pruning) that reads
> only the columns a query actually needs. With columnar formats it cuts I/O
> directly and shrinks the bytes that later have to be [shuffled](#shuffle).

**See also:** [Predicate pushdown](#predicate-pushdown) · [Catalyst](#catalyst) · [Deep dive](../books/01-engineering-mastery/module-02-apis-and-execution-internals/03-spark-sql-execution-and-catalyst.md)

### compute()

> The method every [RDD](#rdd) implements to produce an iterator over one
> [partition](#partition). Source RDDs read from storage; transformation RDDs wrap
> their parent's iterator, so calling it builds a recursive, pipelined iterator
> chain back to the source.

**See also:** [RDD](#rdd) · [Partition](#partition) · [Deep dive](../books/01-engineering-mastery/module-02-apis-and-execution-internals/02-rdd-execution-engine-internals.md)

### DAG scheduler

> The component that receives the execution lineage, detects shuffle boundaries,
> and splits the work into [stages](#stage). [Catalyst](#catalyst) optimization
> happens before this step.

**See also:** [Task scheduler](#task-scheduler) · [Stage](#stage) · [Deep dive](../books/01-engineering-mastery/module-01-spark-architecture/08-dag-scheduler.md)

### Data locality

> The scheduler's preference to run a [task](#task) where its input already
> resides. Levels run PROCESS_LOCAL → NODE_LOCAL → RACK_LOCAL → ANY, with
> `spark.locality.wait` (default 3s) before each fallback. Caching raises locality
> to PROCESS_LOCAL for reuse.

**See also:** [Task scheduler](#task-scheduler) · [BlockManager](#blockmanager) · [Deep dive](../books/01-engineering-mastery/module-02-apis-and-execution-internals/02-rdd-execution-engine-internals.md)

### Data skew

> An uneven distribution of data across partitions, where one key (or a few keys)
> has far more rows than the rest, so a single [task](#task) does most of the work
> and dominates the stage's runtime. Adding executors does not fix it.

**See also:** [Shuffle](#shuffle) · [Partition](#partition) · [Deep dive](../books/01-engineering-mastery/module-02-apis-and-execution-internals/01-evolution-of-spark-apis.md)

### DataFrame

> A distributed collection of rows with a schema, represented as a logical plan
> rather than materialized data. It is the primary high-level API surface.

**See also:** [Lazy evaluation](#lazy-evaluation) · [SparkSession](#sparksession) · [Deep dive](../books/01-engineering-mastery/module-01-spark-architecture/06-dataframes.md)

### Dataset

> A typed, distributed collection available in Scala and Java that keeps
> [Catalyst](#catalyst) optimization while adding compile-time type safety through
> [encoders](#encoder). PySpark exposes [DataFrames](#dataframe) instead.

**See also:** [DataFrame](#dataframe) · [Encoder](#encoder) · [Deep dive](../books/01-engineering-mastery/module-02-apis-and-execution-internals/01-evolution-of-spark-apis.md)

### Driver

> The process that owns the [SparkSession](#sparksession) and
> [SparkContext](#sparkcontext), runs [Catalyst](#catalyst), creates jobs,
> stages, and tasks, schedules work, and collects results.

**See also:** [Executor](#executor) · [Worker node](#worker-node) · [Deep dive](../books/01-engineering-mastery/module-01-spark-architecture/03-driver-executors-and-worker-nodes.md)

### Dynamic allocation

> Spark's ability to adjust an application's executor count from scheduler
> backlog and executor idleness, within configured minimum and maximum bounds.
> The cluster manager must still approve and supply every requested executor.

**See also:** [Executor](#executor) · [YARN](#yarn) · [Deep dive](../books/01-engineering-mastery/module-02-apis-and-execution-internals/05-partitions-memory-dynamic-allocation-and-production-debugging.md)

### Encoder

> The mechanism a [Dataset](#dataset) uses to convert between JVM objects and
> Spark's internal binary row format, enabling type safety without giving up
> Catalyst optimization.

**See also:** [Dataset](#dataset) · [UnsafeRow](#unsaferow) · [Deep dive](../books/01-engineering-mastery/module-02-apis-and-execution-internals/01-evolution-of-spark-apis.md)

### Exchange

> The physical-plan operator that moves data between [stages](#stage) — a
> [shuffle](#shuffle) (`ShuffleExchangeExec`) or a broadcast
> (`BroadcastExchangeExec`). Each shuffle `Exchange` marks a stage boundary;
> counting them in a plan counts the shuffles.

**See also:** [Shuffle](#shuffle) · [Physical plan](#physical-plan) · [Deep dive](../books/01-engineering-mastery/module-02-apis-and-execution-internals/04-spark-joins-and-shuffle-deep-dive.md)

### Execution memory

> The part of Spark's managed [unified memory](#unified-memory-model) used by
> active computation such as aggregations, joins, sorts, and shuffle buffers.
> When buffered state cannot fit, operators may [spill](#spill) to disk.

**See also:** [Storage memory](#storage-memory) · [Spill](#spill) · [Deep dive](../books/01-engineering-mastery/module-02-apis-and-execution-internals/05-partitions-memory-dynamic-allocation-and-production-debugging.md)

### Executor

> A process that runs [tasks](#task), processes [partitions](#partition), caches
> data, performs shuffles, and returns results to the [driver](#driver). One task
> processes exactly one partition.

**See also:** [Driver](#driver) · [Worker node](#worker-node) · [Deep dive](../books/01-engineering-mastery/module-01-spark-architecture/03-driver-executors-and-worker-nodes.md)

### External shuffle service

> A long-lived per-node daemon (on YARN/EMR) that serves [shuffle](#shuffle) files
> on behalf of [executors](#executor), so shuffle output survives executor removal.
> This is what lets dynamic allocation reclaim idle executors and lets a job
> tolerate executor loss without recomputing the whole map [stage](#stage).

**See also:** [Shuffle](#shuffle) · [Data locality](#data-locality) · [Deep dive](../books/01-engineering-mastery/module-02-apis-and-execution-internals/04-spark-joins-and-shuffle-deep-dive.md)

### FileScan

> The physical-plan operator that reads a file data source (`FileScan parquet`,
> `FileScan orc`, …). Iceberg typically appears as `BatchScan` with the same
> reading method. `ReadSchema` shows requested columns;
> `PushedFilters` shows [predicate pushdown](#predicate-pushdown) *intent*, not
> proof of Parquet row-group pruning.

**See also:** [Predicate pushdown](#predicate-pushdown) · [Column pruning](#column-pruning) · [Deep dive](../books/01-engineering-mastery/module-02-apis-and-execution-internals/06-explain-and-physical-plan-reading.md)

### InternalRow

> The interface Spark uses to represent a row of data internally during
> execution. Its high-performance implementation is [UnsafeRow](#unsaferow).

**See also:** [UnsafeRow](#unsaferow) · [Physical plan](#physical-plan) · [Deep dive](../books/01-engineering-mastery/module-02-apis-and-execution-internals/01-evolution-of-spark-apis.md)

### Job

> The unit of work created by a single [action](#action). A job is broken into
> [stages](#stage), which are broken into [tasks](#task).

**See also:** [Stage](#stage) · [Task](#task) · [Deep dive](../books/01-engineering-mastery/module-01-spark-architecture/07-jobs-stages-and-tasks.md)

### Lazy evaluation

> The model in which [transformations](#transformation) only build a logical
> plan; no computation runs until an [action](#action) is called.

**See also:** [Transformation](#transformation) · [Action](#action) · [Deep dive](../books/01-engineering-mastery/module-01-spark-architecture/05-lazy-evaluation.md)

### Lineage

> The recorded chain of [transformations](#transformation) that produced a
> dataset. Spark uses lineage to recompute lost [partitions](#partition), which is
> how it provides fault tolerance without replicating data.

**See also:** [RDD](#rdd) · [Transformation](#transformation) · [Deep dive](../books/01-engineering-mastery/module-02-apis-and-execution-internals/01-evolution-of-spark-apis.md)

### Logical plan

> A high-level, unoptimized description of *what* a query computes, built from
> [transformations](#transformation). [Catalyst](#catalyst) optimizes it into a
> [physical plan](#physical-plan) that describes *how* to run it.

**See also:** [Physical plan](#physical-plan) · [Catalyst](#catalyst) · [Deep dive](../books/01-engineering-mastery/module-02-apis-and-execution-internals/01-evolution-of-spark-apis.md)

### Narrow dependency

> A parent-child relationship in which each parent [partition](#partition) is used
> by at most one child partition (for example `map`, `filter`). No data moves
> between [executors](#executor), so narrow transformations pipeline within a
> single [stage](#stage).

**See also:** [Wide dependency](#wide-dependency) · [Stage](#stage) · [Deep dive](../books/01-engineering-mastery/module-02-apis-and-execution-internals/01-evolution-of-spark-apis.md)

### Partition

> A chunk of a distributed dataset. Each partition is processed by exactly one
> [task](#task); storage partitions on disk are distinct from execution
> partitions at runtime.

**See also:** [Task](#task) · [Executor](#executor) · [Deep dive](../books/01-engineering-mastery/module-01-spark-architecture/12-partitions.md)

### Partitioner

> The rule that maps a key to a [partition](#partition) index for key-based
> [RDDs](#rdd) (for example `HashPartitioner`, `RangePartitioner`). It determines
> how a [shuffle](#shuffle) redistributes rows.

**See also:** [Partition](#partition) · [Shuffle](#shuffle) · [Deep dive](../books/01-engineering-mastery/module-02-apis-and-execution-internals/02-rdd-execution-engine-internals.md)

### Physical plan

> The executable description of a query that [Catalyst](#catalyst) produces from
> the optimized [logical plan](#logical-plan). Executing it (via
> `SparkPlan.doExecute()`) is what creates the [RDD](#rdd) of rows.

**See also:** [Logical plan](#logical-plan) · [Query execution](#query-execution) · [Deep dive](../books/01-engineering-mastery/module-02-apis-and-execution-internals/01-evolution-of-spark-apis.md)

### Predicate pushdown

> A [Catalyst](#catalyst) optimization that moves filters as close to the data
> source as possible so rows are eliminated before they are read or
> [shuffled](#shuffle). Visible as `PushedFilters` in a scan node; formats such as
> Parquet and Iceberg can use it to skip whole files via statistics.

**See also:** [Column pruning](#column-pruning) · [Catalyst](#catalyst) · [Deep dive](../books/01-engineering-mastery/module-02-apis-and-execution-internals/03-spark-sql-execution-and-catalyst.md)

### Preferred locations

> The hosts or executors where a [partition](#partition)'s input already lives,
> returned by an [RDD](#rdd) so the [task scheduler](#task-scheduler) can place the
> task with [data locality](#data-locality).

**See also:** [Data locality](#data-locality) · [BlockManager](#blockmanager) · [Deep dive](../books/01-engineering-mastery/module-02-apis-and-execution-internals/02-rdd-execution-engine-internals.md)

### Query execution

> The pipeline that turns a query into runnable work: parsed logical plan →
> analyzed logical plan → optimized logical plan → [physical plan](#physical-plan).
> The [RDD](#rdd) is created only after the physical plan.

**See also:** [Catalyst](#catalyst) · [Physical plan](#physical-plan) · [Deep dive](../books/01-engineering-mastery/module-02-apis-and-execution-internals/01-evolution-of-spark-apis.md)

### RDD

> Resilient Distributed Dataset — Spark's low-level abstraction. It stores
> [lineage](#lineage), partitions, dependencies, and the function to compute each
> partition, but not the data itself (unless cached). Higher-level
> [DataFrames](#dataframe) compile down to an `RDD[InternalRow]`.

**See also:** [Lineage](#lineage) · [DataFrame](#dataframe) · [Deep dive](../books/01-engineering-mastery/module-02-apis-and-execution-internals/01-evolution-of-spark-apis.md)

### ResultStage

> The final [stage](#stage) of a [job](#job), which computes the [action](#action)'s
> result — returning it to the driver or writing it out. Contrast with a
> [ShuffleMapStage](#shufflemapstage).

**See also:** [Stage](#stage) · [ShuffleMapStage](#shufflemapstage) · [Deep dive](../books/01-engineering-mastery/module-02-apis-and-execution-internals/02-rdd-execution-engine-internals.md)

### Salting

> A skew-mitigation technique that appends a random suffix to a hot join or
> aggregation key to spread its rows across multiple [partitions](#partition),
> replicating the matching rows on the other side. A manual alternative to
> [AQE](#adaptive-query-execution-aqe) skew handling, at the cost of extra data.

**See also:** [Data skew](#data-skew) · [Adaptive Query Execution (AQE)](#adaptive-query-execution-aqe) · [Deep dive](../books/01-engineering-mastery/module-02-apis-and-execution-internals/04-spark-joins-and-shuffle-deep-dive.md)

### Shuffle

> The redistribution of data across the cluster so that rows with matching keys
> become colocated on the same [partition](#partition). Required for operations
> like `groupBy`, `reduceByKey`, `repartition`, and most joins; it is expensive
> because it writes to disk and moves data over the network.

**See also:** [Data skew](#data-skew) · [Stage](#stage) · [Deep dive](../books/01-engineering-mastery/module-02-apis-and-execution-internals/01-evolution-of-spark-apis.md)

### Shuffled hash join

> A join strategy that shuffles both sides by the key and builds an in-memory hash
> table on the smaller ("build") side of each [partition](#partition), probing it
> with the other side. Avoids the sort of a [sort merge join](#sort-merge-join) but
> can run out of memory if a partition's build side does not fit.

**See also:** [Sort merge join](#sort-merge-join) · [Broadcast join](#broadcast-join) · [Deep dive](../books/01-engineering-mastery/module-02-apis-and-execution-internals/04-spark-joins-and-shuffle-deep-dive.md)

### ShuffleMapStage

> A [stage](#stage) whose output is [shuffle](#shuffle) data for a downstream
> stage. The [DAG scheduler](#dag-scheduler) creates one for each shuffle; the
> final stage of a job is a [ResultStage](#resultstage).

**See also:** [Stage](#stage) · [ResultStage](#resultstage) · [Deep dive](../books/01-engineering-mastery/module-02-apis-and-execution-internals/02-rdd-execution-engine-internals.md)

### Sort merge join

> The default strategy for large equi-joins: hash-partition (shuffle) both sides by
> the join key, sort each [partition](#partition), then merge the two sorted streams
> in a single pass. Scales to huge tables because it streams and spills to disk
> instead of needing a side in memory.

**See also:** [Shuffle](#shuffle) · [Broadcast join](#broadcast-join) · [Deep dive](../books/01-engineering-mastery/module-02-apis-and-execution-internals/04-spark-joins-and-shuffle-deep-dive.md)

### SortAggregate

> A physical aggregation operator that groups by sorting rather than by maintaining
> a hash map (`HashAggregate`). Same query can be planned either way; sort-based
> aggregation stresses sort buffers and [spill](#spill) instead of hash-map memory.

**See also:** [Physical plan](#physical-plan) · [Spill](#spill) · [Deep dive](../books/01-engineering-mastery/module-02-apis-and-execution-internals/06-explain-and-physical-plan-reading.md)

### SparkContext

> The object that manages distributed execution and owns the schedulers
> ([DAG scheduler](#dag-scheduler) and [task scheduler](#task-scheduler)).
> Multiple [SparkSessions](#sparksession) can share one SparkContext.

**See also:** [SparkSession](#sparksession) · [Driver](#driver) · [Deep dive](../books/01-engineering-mastery/module-01-spark-architecture/04-sparksession-vs-sparkcontext.md)

### SparkSession

> The entry point to the DataFrame and SQL APIs. It provides the high-level API,
> while the [SparkContext](#sparkcontext) underneath manages execution.

**See also:** [SparkContext](#sparkcontext) · [DataFrame](#dataframe) · [Deep dive](../books/01-engineering-mastery/module-01-spark-architecture/04-sparksession-vs-sparkcontext.md)

### Spill

> Temporary data a [task](#task) writes to local disk when an in-memory buffer (a
> sort or aggregation) exceeds its memory budget, later merged back. Shown in the
> Spark UI's spill (memory/disk) columns; it is a symptom of oversized partitions
> or [skew](#data-skew), not a separate feature.

**See also:** [Shuffle](#shuffle) · [Data skew](#data-skew) · [Deep dive](../books/01-engineering-mastery/module-02-apis-and-execution-internals/04-spark-joins-and-shuffle-deep-dive.md)

### Stage

> A set of [tasks](#task) that can run without a shuffle in between. The
> [DAG scheduler](#dag-scheduler) creates stages at shuffle boundaries.

**See also:** [Job](#job) · [Task](#task) · [Deep dive](../books/01-engineering-mastery/module-01-spark-architecture/07-jobs-stages-and-tasks.md)

### Storage memory

> The part of Spark's managed [unified memory](#unified-memory-model) used for
> cached and persisted blocks. Execution can evict recomputable storage blocks
> according to Spark's unified-memory rules.

**See also:** [Execution memory](#execution-memory) · [Storage level](#storage-level) · [Deep dive](../books/01-engineering-mastery/module-02-apis-and-execution-internals/05-partitions-memory-dynamic-allocation-and-production-debugging.md)

### Storage level

> The policy describing whether and how an [RDD](#rdd) is cached — memory, disk,
> off-heap, serialization, and replication (for example `MEMORY_AND_DISK`). It is
> `NONE` unless `persist`/`cache` is called.

**See also:** [RDD](#rdd) · [Checkpointing](#checkpointing) · [Deep dive](../books/01-engineering-mastery/module-02-apis-and-execution-internals/02-rdd-execution-engine-internals.md)

### Task

> The smallest unit of execution. One task processes one [partition](#partition)
> on an [executor](#executor).

**See also:** [Stage](#stage) · [Partition](#partition) · [Deep dive](../books/01-engineering-mastery/module-01-spark-architecture/07-jobs-stages-and-tasks.md)

### Task scheduler

> The component that assigns [tasks](#task) to [executors](#executor), handling
> data locality and retries. Executors never pull work; the scheduler pushes it.

**See also:** [DAG scheduler](#dag-scheduler) · [Executor](#executor) · [Deep dive](../books/01-engineering-mastery/module-01-spark-architecture/09-task-scheduler.md)

### Transformation

> An operation that defines a new dataset from an existing one by adding to the
> logical plan. Transformations are lazy and do not execute until an
> [action](#action) runs.

**See also:** [Action](#action) · [Lazy evaluation](#lazy-evaluation) · [Deep dive](../books/01-engineering-mastery/module-01-spark-architecture/05-lazy-evaluation.md)

### Tungsten

> Spark's execution engine for memory and CPU efficiency. It stores rows as
> compact binary [UnsafeRows](#unsaferow), manages memory off-heap, and uses
> [whole-stage code generation](#whole-stage-code-generation) to remove per-row
> interpreter overhead.

**See also:** [UnsafeRow](#unsaferow) · [Whole-stage code generation](#whole-stage-code-generation) · [Deep dive](../books/01-engineering-mastery/module-02-apis-and-execution-internals/01-evolution-of-spark-apis.md)

### Unified memory model

> Spark's managed-memory design in which [execution memory](#execution-memory)
> and [storage memory](#storage-memory) share a region of the executor JVM heap.
> Execution can borrow space and evict recomputable storage blocks when needed.

**See also:** [Execution memory](#execution-memory) · [Storage memory](#storage-memory) · [Deep dive](../books/01-engineering-mastery/module-02-apis-and-execution-internals/05-partitions-memory-dynamic-allocation-and-production-debugging.md)

### UnsafeRow

> The high-performance implementation of [InternalRow](#internalrow): a compact
> binary layout (part of the Tungsten engine) that stores a row in a contiguous
> region of memory to reduce object overhead and improve CPU-cache efficiency.

**See also:** [InternalRow](#internalrow) · [Encoder](#encoder) · [Deep dive](../books/01-engineering-mastery/module-02-apis-and-execution-internals/01-evolution-of-spark-apis.md)

### Whole-stage code generation

> A [Tungsten](#tungsten) technique that fuses a chain of physical operators within
> a [stage](#stage) into a single generated Java function, eliminating per-operator
> virtual calls and intermediate rows. Introduced in Spark 2.0; the `*` markers in
> `explain()` output denote fused operators.

**See also:** [Tungsten](#tungsten) · [Physical plan](#physical-plan) · [Deep dive](../books/01-engineering-mastery/module-02-apis-and-execution-internals/01-evolution-of-spark-apis.md)

### Wide dependency

> A parent-child relationship in which a child [partition](#partition) can depend on
> many parent partitions (for example `groupByKey`, `join` on non-copartitioned
> data). Producing the child requires a [shuffle](#shuffle), which forces a
> [stage](#stage) boundary.

**See also:** [Narrow dependency](#narrow-dependency) · [Shuffle](#shuffle) · [Deep dive](../books/01-engineering-mastery/module-02-apis-and-execution-internals/01-evolution-of-spark-apis.md)

### Worker node

> A machine in the cluster that hosts one or more [executors](#executor).

**See also:** [Executor](#executor) · [Driver](#driver) · [Deep dive](../books/01-engineering-mastery/module-01-spark-architecture/03-driver-executors-and-worker-nodes.md)

### YARN

> A cluster resource manager that arbitrates CPU and memory and launches Spark
> application and executor containers. Spark requests executors; YARN decides
> whether queue policy and physical resources allow those containers.

**See also:** [Dynamic allocation](#dynamic-allocation) · [Executor](#executor) · [Deep dive](../books/01-engineering-mastery/module-02-apis-and-execution-internals/05-partitions-memory-dynamic-allocation-and-production-debugging.md)
