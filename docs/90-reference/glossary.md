---
title: Glossary
description: Canonical, single-source definitions for terms used across the handbook.
status: living
audience: all
tags: [glossary, reference]
owner: "@spark-handbook/maintainers"
created: 2026-07-09
updated: 2026-07-17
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

### Catalyst

> Spark's query optimizer. It turns a logical plan into an optimized physical
> plan before execution is scheduled.

**See also:** [DAG scheduler](#dag-scheduler) · [DataFrame](#dataframe) · [Deep dive](../books/01-engineering-mastery/module-01-spark-architecture/10-end-to-end-execution.md)

### DAG scheduler

> The component that receives the execution lineage, detects shuffle boundaries,
> and splits the work into [stages](#stage). [Catalyst](#catalyst) optimization
> happens before this step.

**See also:** [Task scheduler](#task-scheduler) · [Stage](#stage) · [Deep dive](../books/01-engineering-mastery/module-01-spark-architecture/08-dag-scheduler.md)

### DataFrame

> A distributed collection of rows with a schema, represented as a logical plan
> rather than materialized data. It is the primary high-level API surface.

**See also:** [Lazy evaluation](#lazy-evaluation) · [SparkSession](#sparksession) · [Deep dive](../books/01-engineering-mastery/module-01-spark-architecture/06-dataframes.md)

### Driver

> The process that owns the [SparkSession](#sparksession) and
> [SparkContext](#sparkcontext), runs [Catalyst](#catalyst), creates jobs,
> stages, and tasks, schedules work, and collects results.

**See also:** [Executor](#executor) · [Worker node](#worker-node) · [Deep dive](../books/01-engineering-mastery/module-01-spark-architecture/03-driver-executors-and-worker-nodes.md)

### Executor

> A process that runs [tasks](#task), processes [partitions](#partition), caches
> data, performs shuffles, and returns results to the [driver](#driver). One task
> processes exactly one partition.

**See also:** [Driver](#driver) · [Worker node](#worker-node) · [Deep dive](../books/01-engineering-mastery/module-01-spark-architecture/03-driver-executors-and-worker-nodes.md)

### Job

> The unit of work created by a single [action](#action). A job is broken into
> [stages](#stage), which are broken into [tasks](#task).

**See also:** [Stage](#stage) · [Task](#task) · [Deep dive](../books/01-engineering-mastery/module-01-spark-architecture/07-jobs-stages-and-tasks.md)

### Lazy evaluation

> The model in which [transformations](#transformation) only build a logical
> plan; no computation runs until an [action](#action) is called.

**See also:** [Transformation](#transformation) · [Action](#action) · [Deep dive](../books/01-engineering-mastery/module-01-spark-architecture/05-lazy-evaluation.md)

### Partition

> A chunk of a distributed dataset. Each partition is processed by exactly one
> [task](#task); storage partitions on disk are distinct from execution
> partitions at runtime.

**See also:** [Task](#task) · [Executor](#executor) · [Deep dive](../books/01-engineering-mastery/module-01-spark-architecture/12-partitions.md)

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

### Worker node

> A machine in the cluster that hosts one or more [executors](#executor).

**See also:** [Executor](#executor) · [Driver](#driver) · [Deep dive](../books/01-engineering-mastery/module-01-spark-architecture/03-driver-executors-and-worker-nodes.md)
