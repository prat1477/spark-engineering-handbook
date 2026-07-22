---
title: Glossary
description: Canonical, single-source definitions for terms used across the handbook.
status: living
audience: all
tags: [glossary, reference]
owner: "@spark-handbook/maintainers"
created: 2026-07-09
updated: 2026-07-22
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

### Broadcast join

> A join strategy in which the small side is copied in full to every
> [executor](#executor) so the large side is joined locally without a
> [shuffle](#shuffle). Chosen automatically below
> `spark.sql.autoBroadcastJoinThreshold` (default 10 MiB), or forced with a
> `broadcast()` hint.

**See also:** [Shuffle](#shuffle) · [Bucketing](#bucketing) · [Deep dive](../books/01-engineering-mastery/module-02-apis-and-execution-internals/01-evolution-of-spark-apis.md)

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

### DAG scheduler

> The component that receives the execution lineage, detects shuffle boundaries,
> and splits the work into [stages](#stage). [Catalyst](#catalyst) optimization
> happens before this step.

**See also:** [Task scheduler](#task-scheduler) · [Stage](#stage) · [Deep dive](../books/01-engineering-mastery/module-01-spark-architecture/08-dag-scheduler.md)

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

### Encoder

> The mechanism a [Dataset](#dataset) uses to convert between JVM objects and
> Spark's internal binary row format, enabling type safety without giving up
> Catalyst optimization.

**See also:** [Dataset](#dataset) · [UnsafeRow](#unsaferow) · [Deep dive](../books/01-engineering-mastery/module-02-apis-and-execution-internals/01-evolution-of-spark-apis.md)

### Executor

> A process that runs [tasks](#task), processes [partitions](#partition), caches
> data, performs shuffles, and returns results to the [driver](#driver). One task
> processes exactly one partition.

**See also:** [Driver](#driver) · [Worker node](#worker-node) · [Deep dive](../books/01-engineering-mastery/module-01-spark-architecture/03-driver-executors-and-worker-nodes.md)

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

> A high-level, unoptimized description of _what_ a query computes, built from
> [transformations](#transformation). [Catalyst](#catalyst) optimizes it into a
> [physical plan](#physical-plan) that describes _how_ to run it.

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

### Physical plan

> The executable description of a query that [Catalyst](#catalyst) produces from
> the optimized [logical plan](#logical-plan). Executing it (via
> `SparkPlan.doExecute()`) is what creates the [RDD](#rdd) of rows.

**See also:** [Logical plan](#logical-plan) · [Query execution](#query-execution) · [Deep dive](../books/01-engineering-mastery/module-02-apis-and-execution-internals/01-evolution-of-spark-apis.md)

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

### Shuffle

> The redistribution of data across the cluster so that rows with matching keys
> become colocated on the same [partition](#partition). Required for operations
> like `groupBy`, `reduceByKey`, `repartition`, and most joins; it is expensive
> because it writes to disk and moves data over the network.

**See also:** [Data skew](#data-skew) · [Stage](#stage) · [Deep dive](../books/01-engineering-mastery/module-02-apis-and-execution-internals/01-evolution-of-spark-apis.md)

### SparkContext

> The object that manages distributed execution and owns the schedulers
> ([DAG scheduler](#dag-scheduler) and [task scheduler](#task-scheduler)).
> Multiple [SparkSessions](#sparksession) can share one SparkContext.

**See also:** [SparkSession](#sparksession) · [Driver](#driver) · [Deep dive](../books/01-engineering-mastery/module-01-spark-architecture/04-sparksession-vs-sparkcontext.md)

### SparkSession

> The entry point to the DataFrame and SQL APIs. It provides the high-level API,
> while the [SparkContext](#sparkcontext) underneath manages execution.

**See also:** [SparkContext](#sparkcontext) · [DataFrame](#dataframe) · [Deep dive](../books/01-engineering-mastery/module-01-spark-architecture/04-sparksession-vs-sparkcontext.md)

### Stage

> A set of [tasks](#task) that can run without a shuffle in between. The
> [DAG scheduler](#dag-scheduler) creates stages at shuffle boundaries.

**See also:** [Job](#job) · [Task](#task) · [Deep dive](../books/01-engineering-mastery/module-01-spark-architecture/07-jobs-stages-and-tasks.md)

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
