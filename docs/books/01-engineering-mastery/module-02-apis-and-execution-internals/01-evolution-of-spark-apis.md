---
title: "Lesson 1 — Evolution of Spark APIs (RDD → DataFrame → Dataset)"
description: A first-principles, long-form treatment of why Spark's APIs evolved, how a query becomes distributed work through Catalyst and physical planning, and why every DataFrame still runs as an RDD of rows.
status: draft
audience: advanced
tags: [module-2, apis, rdd, dataframe, dataset, catalyst, tungsten, shuffle, skew, aqe, internals]
owner: "@spark-handbook/maintainers"
created: 2026-07-21
updated: 2026-07-22
---

# Lesson 1 — Evolution of Spark APIs (RDD → DataFrame → Dataset)

Apache Spark exposes three ways to describe a distributed computation: the
[RDD](../../../90-reference/glossary.md#rdd), the
[DataFrame](../../../90-reference/glossary.md#dataframe), and the
[Dataset](../../../90-reference/glossary.md#dataset).
Newcomers treat these as three competing tools and agonize over which to pick.
Senior and staff engineers see them differently: as three layers of the *same*
engine, each added to remove a specific limitation of the one before it, and all
three collapsing onto one physical execution path.

This chapter builds that understanding from first principles.
It explains what each abstraction is, why it exists, how it works internally,
where it lives in the Spark source tree, and how it behaves in production.
Everything is anchored to a single, unchanging pipeline that turns your code into
work on a cluster:

```text
User Code
  ↓
DataFrame
  ↓
QueryExecution
  ↓
Logical Plan
  ↓
Catalyst
  ↓
Physical Plan
  ↓
SparkPlan.doExecute()
  ↓
RDD[InternalRow]
  ↓
DAGScheduler
  ↓
TaskScheduler
  ↓
Tasks
  ↓
Executors
```

Keep this diagram in view. Every section returns to it and explains one more
transition, until by the end you can narrate the whole path from a line of
PySpark to bytes moving between executors.

Unless a behavior is version-specific, this chapter describes Apache Spark 3.5.x.
Where a default or behavior changed, the version is called out explicitly.

## Learning objectives

After working through this chapter you can explain, from first principles:

- Why Spark evolved from RDDs to DataFrames and Datasets, and what engineering
  pressure produced each step.
- Why the DataFrame API is *declarative* and why Spark is *lazy*, and how those
  two properties enable optimization.
- The full [query execution](../../../90-reference/glossary.md#query-execution)
  lifecycle: parsed, analyzed, optimized, physical, and executed plans.
- What the [Catalyst](../../../90-reference/glossary.md#catalyst) optimizer does
  and *why each rule exists*.
- What a [physical plan](../../../90-reference/glossary.md#physical-plan) is, how
  `SparkPlan.doExecute()` produces an
  [RDD](../../../90-reference/glossary.md#rdd), and why Spark still runs on RDDs
  internally.
- The internal row formats
  ([InternalRow](../../../90-reference/glossary.md#internalrow) and
  [UnsafeRow](../../../90-reference/glossary.md#unsaferow)) and how
  [Tungsten](../../../90-reference/glossary.md#tungsten) whole-stage code
  generation removes interpretation overhead.
- What [encoders](../../../90-reference/glossary.md#encoder) do, why Datasets are
  type-safe, and why PySpark has no Dataset.
- Why [shuffle](../../../90-reference/glossary.md#shuffle) exists, why `groupBy`
  and joins force it, and how partial aggregation,
  [broadcast joins](../../../90-reference/glossary.md#broadcast-join),
  [bucketing](../../../90-reference/glossary.md#bucketing), and
  [AQE](../../../90-reference/glossary.md#adaptive-query-execution-aqe) reduce it.
- How [data skew](../../../90-reference/glossary.md#data-skew) arises and why
  adding executors does not fix it.
- How every concept above maps onto the Spark UI so you can debug real jobs.

---

## 1. Introduction

### The problem distributed computing solves

A single machine has a fixed budget of CPU, memory, disk, and network bandwidth.
When the data you must process no longer fits in that budget — when a day of
click logs is terabytes, or a feature table has hundreds of billions of rows —
you have two choices: buy a bigger machine, or spread the work across many
smaller ones.
Vertical scaling (a bigger machine) hits physical and economic ceilings quickly.
Horizontal scaling (many machines) is effectively unbounded, but it introduces
the hard problems that define distributed systems: partial failure, data movement
over the network, coordination, and stragglers.

Every abstraction in this chapter exists to hide some of that difficulty while
still letting you reason about the parts that matter for performance.
That tension — hide the hard parts, but expose the ones that determine cost — is
the through-line of Spark's API evolution.

#### The three hard problems distribution creates

Spreading work across machines introduces three problems that a single machine does
not have, and every design choice in Spark is a response to one of them:

- **Partial failure.** With enough machines, one *will* fail during a job. The
  engine must recover a lost piece of work without restarting everything. Spark's
  answer is lineage-based recomputation.
- **Data movement.** Combining related records that live on different machines
  requires moving data over the network — the [shuffle](../../../90-reference/glossary.md#shuffle).
  Movement is the dominant cost at scale, so the engine and the engineer both work to
  minimize it.
- **Coordination.** Someone must decide what runs where and in what order. Spark
  centralizes planning in the [driver](../../../90-reference/glossary.md#driver) and
  distributes execution to [executors](../../../90-reference/glossary.md#executor),
  a split covered in [Module 1](../module-01-spark-architecture/index.md).

Keep these three in mind: the RDD exists mostly to solve failure, the structured
APIs mostly to reduce movement (by letting the optimizer prune and reorder), and the
schedulers to handle coordination.

### The Hadoop MapReduce era and its limits

Before Spark, the dominant open-source engine for large-scale batch processing
was Hadoop MapReduce.
MapReduce gave the industry two things that were genuinely new at scale: a simple
programming model (`map` then `reduce`) and a fault-tolerance strategy that
assumed machines *will* fail and recovered by re-running deterministic work.

Its limitations, though, were structural:

- **It materialized everything to disk between stages.** Each MapReduce job wrote
  its output to HDFS, and the next job read it back.
  A multi-step pipeline became a chain of jobs, each paying the full cost of
  writing and re-reading the entire dataset.
- **Iterative algorithms were pathological.** Machine learning and graph
  algorithms revisit the same dataset many times.
  On MapReduce, every iteration reloaded the data from disk, so ten iterations
  meant ten full disk round-trips of the working set.
- **The programming model was too low-level.** Expressing a join or a grouped
  aggregation in raw MapReduce required boilerplate, manual key design, and
  careful reasoning about the shuffle — for every job.
- **There was no query optimizer.** MapReduce ran exactly the steps you wrote, in
  the order you wrote them. It could not reorder a filter to run earlier or drop
  a column you never used.

> [!NOTE]
> The single most important limitation was disk materialization between steps.
> Holding intermediate results in memory across steps is the core idea that made
> Spark an order of magnitude faster on iterative and multi-stage workloads.

### The birth of Spark

Spark began at UC Berkeley's AMPLab and was introduced in the 2012 paper
*Resilient Distributed Datasets: A Fault-Tolerant Abstraction for In-Memory
Cluster Computing*.
Its central contribution was the RDD: a distributed collection you can keep in
memory across steps, whose fault tolerance comes not from replication but from
*lineage* — a recorded recipe for recomputing any lost piece from its inputs.

That one idea addressed MapReduce's biggest problem.
Because RDDs can stay in memory between operations, an iterative algorithm loads
the data once and reuses it, and a multi-step pipeline no longer round-trips
through HDFS between every step.
The same lineage that enables in-memory caching also provides recovery: if a
partition is lost when a machine dies, Spark recomputes just that partition from
its parents rather than re-running the whole job.

### Why the APIs evolved after RDDs

The RDD solved the *performance* problem but left two others open.

First, an RDD is *opaque*.
It holds a chain of user-supplied functions (`map(f)`, `filter(g)`), and Spark
cannot see inside those functions.
It cannot know that `g` only reads two of the fifty columns, or that a filter
could run before a join.
It must execute exactly what you wrote.

Second, an RDD has *no schema*.
It is a distributed collection of arbitrary JVM objects.
That flexibility is powerful, but it means Spark cannot lay data out compactly,
cannot generate specialized code, and cannot expose a SQL interface.

The DataFrame and Dataset APIs were introduced to close those gaps without
giving up the RDD's distribution and fault tolerance.
They add a schema and a *declarative* description of the computation, which is
exactly what an optimizer needs to rewrite your query into something faster.
The rest of this chapter is, in effect, the detailed story of how that works.

---

## 2. Big picture: how Module 2 connects to Module 1

[Module 1](../module-01-spark-architecture/index.md) established the runtime
*machinery* of Spark: the [driver](../../../90-reference/glossary.md#driver) plans
work, the [DAG scheduler](../../../90-reference/glossary.md#dag-scheduler) and
[task scheduler](../../../90-reference/glossary.md#task-scheduler) turn that plan
into units of execution, and
[executors](../../../90-reference/glossary.md#executor) run
[tasks](../../../90-reference/glossary.md#task) over
[partitions](../../../90-reference/glossary.md#partition).
In shorthand:

```text
Driver
  ↓
Schedulers
  ↓
Tasks
  ↓
Executors
```

Module 1 answered *how the cluster runs work*.
This module answers a different question: **what flows through that machinery, and
where does it come from?**

The answer is the pipeline from the introduction.
Your DataFrame code is compiled — through
[QueryExecution](../../../90-reference/glossary.md#query-execution), Catalyst, and
physical planning — into an
[`RDD[InternalRow]`](../../../90-reference/glossary.md#internalrow).
That RDD is precisely the input the Module 1 machinery consumes.

```mermaid
flowchart TD
  subgraph M2["Module 2 — what is produced"]
    uc[User code] --> df[DataFrame]
    df --> qe[QueryExecution]
    qe --> lp[Logical plan]
    lp --> cat[Catalyst]
    cat --> pp[Physical plan]
    pp --> de["SparkPlan.doExecute()"]
    de --> rdd["RDD[InternalRow]"]
  end
  subgraph M1["Module 1 — how it runs"]
    rdd --> dag[DAGScheduler]
    dag --> ts[TaskScheduler]
    ts --> tasks[Tasks]
    tasks --> exec[Executors]
  end
```

The seam between the two modules is the RDD.
Module 2 is the *compiler front end and optimizer*; Module 1 is the *runtime*.
Understanding the seam is what lets you reason end to end: when a DataFrame query
is slow, the cause is either in what Module 2 produced (a bad plan, an
unnecessary shuffle) or in how Module 1 ran it (skew, spilled tasks, lost
executors) — and the Spark UI lets you tell which.

> [!TIP]
> Whenever you are stuck on a Spark problem, locate it on the pipeline first.
> "Is this a planning problem or an execution problem?" narrows the search space
> before you read a single line of logs.

---

## 3. The evolution timeline

The three APIs arrived in a deliberate order, each motivated by a concrete
engineering need.

```mermaid
flowchart LR
  rdd["RDD (2011–2012)<br/>Distribution + fault tolerance"]
  df["DataFrame (Spark 1.3, 2015)<br/>Schema + Catalyst optimization"]
  ds["Dataset (Spark 1.6, 2016)<br/>Type safety + encoders"]
  rdd --> df --> ds
```

| API | Introduced | Adds over the previous | Gives up |
| --- | --- | --- | --- |
| RDD | Spark 1.0 (2014) | Distribution, in-memory caching, lineage recovery | Nothing — it is the base |
| DataFrame | Spark 1.3 (2015) | Schema, declarative API, Catalyst, columnar layout | Compile-time type safety |
| Dataset | Spark 1.6 (2016) | Compile-time type safety via encoders | Available only on the JVM (Scala/Java) |

### The engineering motivation behind each step

**RDD → DataFrame.**
The motivation was *optimization and density*.
Once Spark knows the schema and sees a declarative plan instead of opaque
lambdas, it can reorder and prune the query and store rows in a compact binary
layout instead of as boxed JVM objects.
This is where Catalyst and [Tungsten](../../../90-reference/glossary.md#tungsten)
enter, and it is why DataFrame code often beats hand-written RDD code.

**DataFrame → Dataset.**
The motivation was *type safety without losing optimization*.
A DataFrame in Scala is `Dataset[Row]`, where `Row` is untyped — a wrong column
name or type fails at run time, not compile time.
The Dataset API reintroduces the compiler's help through
[encoders](../../../90-reference/glossary.md#encoder), which map between JVM
objects and Spark's internal binary format while preserving Catalyst's ability to
optimize.

**Why the line stops at Dataset in the JVM.**
In dynamically typed Python, compile-time type safety has no meaning, so PySpark
exposes the DataFrame (`Dataset[Row]`) and not the typed Dataset.
The reasons are explored in detail in [Section 10](#10-dataset).

### Which API to use today

Understanding the evolution leads to a simple decision rule for modern code:

- **Default to the DataFrame / Spark SQL API.** It is available in every language,
  gets the full benefit of Catalyst and Tungsten, and expresses the vast majority of
  ETL and analytics work concisely.
- **Reach for the Dataset API (Scala/Java) when type safety pays off** — large,
  long-lived codebases where catching a wrong field at compile time prevents costly
  run-time failures — while preferring column expressions over lambdas on hot paths
  so Catalyst can still optimize.
- **Drop to the RDD API only when you must** — record-level logic the structured
  APIs cannot express, custom partitioning, or RDD-based library integration —
  accepting the loss of optimization.

In PySpark specifically, the choice collapses to "use the DataFrame API, and prefer
built-in functions over Python UDFs." Everything else in this chapter explains why
that guidance produces fast jobs.

> [!IMPORTANT]
> The three APIs are not a hierarchy of "better" and "worse."
> They are layers. Under the hood, a DataFrame and a Dataset both become an
> `RDD[InternalRow]`. Choosing among them is about the *interface* you want, not
> about a different execution engine.

---

## 4. RDD (Resilient Distributed Dataset)

The RDD is the foundation everything else compiles down to.
You will rarely write RDD code in modern Spark, but you cannot reason about
DataFrame performance without understanding the RDD underneath, because the RDD is
what the schedulers actually run.

### Definition

An RDD is an immutable, partitioned, distributed collection of records that can
be operated on in parallel, and whose fault tolerance comes from
[lineage](../../../90-reference/glossary.md#lineage) rather than replication.
Unpacking that sentence word by word:

- **Immutable.** An RDD is never modified in place.
  A [transformation](../../../90-reference/glossary.md#transformation) produces a
  *new* RDD that describes how to derive itself from its parent.
  Immutability is what makes recomputation safe: the inputs cannot have changed
  underneath you.
- **Partitioned.** The collection is split into
  [partitions](../../../90-reference/glossary.md#partition), each a contiguous
  slice of the data. A partition is the unit of parallelism: one
  [task](../../../90-reference/glossary.md#task) processes exactly one partition.
- **Distributed.** Partitions live across the
  [executors](../../../90-reference/glossary.md#executor) of the cluster, so the
  collection as a whole can exceed any single machine's memory.
- **Resilient.** If a partition is lost, Spark rebuilds it from the RDD's lineage
  rather than from a replicated copy.

### Motivation

The RDD exists to give you a *programmable, fault-tolerant, in-memory* view of
distributed data.
Before RDDs, fault tolerance at scale meant either replication (expensive in
storage) or re-running whole jobs (expensive in time).
Lineage-based recovery is cheap in both dimensions: you store a compact recipe,
not extra copies, and on failure you recompute only what was lost.
That property is what let Spark keep working data in memory across steps without
sacrificing the "machines will fail" guarantee that made Hadoop trustworthy.

### Internal working

An RDD is best understood as *metadata plus a function*, not as data.
The abstract class defines five properties; the first three are required and the
last two are optional.

| Property | Question it answers | Required |
| --- | --- | --- |
| `partitions` | How is the data split? | Yes |
| `dependencies` | Which parent RDDs and partitions feed this one? | Yes |
| `compute()` | How do I produce the records of one partition? | Yes |
| `partitioner` | How are keys assigned to partitions? | Optional |
| `preferredLocations` | Where should each partition's task run? | Optional |

#### Partitions

A partition is a lazy pointer to a slice of data, not the data itself.
For an RDD read from HDFS or S3, a partition typically corresponds to a file
block or split; for a shuffled RDD, it corresponds to one reducer's key range.
The number of partitions sets the maximum parallelism of the stage that processes
the RDD: 200 partitions can occupy at most 200 task slots at once.

#### Dependencies: narrow vs. wide

Each RDD records how its partitions depend on its parents' partitions.
This is one of the most important distinctions in all of Spark, because it
determines stage boundaries and whether a shuffle is required.

- A [narrow dependency](../../../90-reference/glossary.md#narrow-dependency) means
  each parent partition is used by at most one child partition (`map`, `filter`,
  `union`). No data needs to move between executors, so these operations pipeline
  within a single [stage](../../../90-reference/glossary.md#stage).
- A [wide dependency](../../../90-reference/glossary.md#wide-dependency) means a
  child partition can depend on *many* parent partitions (`groupByKey`,
  `reduceByKey`, `join` on non-copartitioned data). Producing the child requires
  a [shuffle](../../../90-reference/glossary.md#shuffle), which forces a stage
  boundary.

```mermaid
flowchart LR
  subgraph Narrow["Narrow dependency (no shuffle)"]
    p1[Parent p0] --> c1[Child p0]
    p2[Parent p1] --> c2[Child p1]
  end
  subgraph Wide["Wide dependency (shuffle)"]
    q1[Parent p0] --> d1[Child p0]
    q1 --> d2[Child p1]
    q2[Parent p1] --> d1
    q2 --> d2
  end
```

> [!IMPORTANT]
> Narrow vs. wide is the single most useful lens for predicting performance.
> Narrow transformations are effectively free to chain; a wide transformation is
> a shuffle, and shuffles dominate the cost of most real jobs.

#### compute()

`compute()` is the function that materializes the records of a single partition
when a [task](../../../90-reference/glossary.md#task) runs.
It is the only place actual data is produced, and it runs on the executor, not
the driver.
For a `map` RDD, `compute()` pulls records from the parent partition and applies
your function one record at a time — iterator in, iterator out — which is why
narrow transformations pipeline without materializing intermediate collections.

#### Preferred locations

`preferredLocations` expresses data locality: for an HDFS partition, the hosts
holding that block.
The scheduler uses this hint to place a task where its input already lives,
avoiding a network read.
This is the mechanism behind the "move computation to the data" principle;
[Section 12](#12-the-spark-ui) shows how locality levels surface in the UI.

#### Lineage and fault tolerance

Because each RDD records its parents and its `compute()` function, the full chain
back to the source is a directed acyclic graph called the *lineage*.
On failure, the [DAG scheduler](../../../90-reference/glossary.md#dag-scheduler)
walks the lineage and recomputes only the missing partitions.
Long lineages (thousands of iterations) become expensive to recover and can even
overflow the driver's stack when serialized; `checkpoint()` truncates a lineage
by persisting an RDD to reliable storage and dropping its ancestry.

#### RDD metadata and its relationship with tasks

The relationship among these pieces is what the scheduler consumes:

```text
RDD (metadata: partitions, dependencies, compute)
  ↓  DAGScheduler splits at wide dependencies
Stage (a set of pipelined narrow transformations)
  ↓  one task per partition
Task (runs compute() for one partition on one executor)
```

One RDD partition becomes one task.
A chain of narrowly dependent RDDs becomes one stage whose tasks run the whole
chain as a pipeline.
A wide dependency ends the stage and starts a new one after the shuffle.

#### Persistence and storage levels

By default an RDD is *not* retained after it is computed; the next
[action](../../../90-reference/glossary.md#action) that needs it recomputes it from
lineage.
`persist()` (and its shorthand `cache()`) tells Spark to keep an RDD's partitions
after their first computation so later actions reuse them.
The `StorageLevel` controls *where* and *how*:

| Storage level | Keeps data | Notes |
| --- | --- | --- |
| `MEMORY_ONLY` | Deserialized objects in heap | Fastest reuse; recomputes partitions that do not fit |
| `MEMORY_ONLY_SER` | Serialized bytes in heap | Smaller footprint, more CPU to read |
| `MEMORY_AND_DISK` | Memory, spilling to disk | The DataFrame `cache()` default (as `MEMORY_AND_DISK`) |
| `DISK_ONLY` | Disk | For data too large to hold in memory |

The decision to cache is a cost trade: you spend memory (and possibly disk) to
avoid recomputation.
Cache only what is reused across multiple actions, and release it with
`unpersist()` when done so it does not evict data that is still needed.

#### Partitioners

A pair RDD (an RDD of key-value tuples) can carry a `Partitioner` that decides which
partition a key belongs to — usually a `HashPartitioner` or a `RangePartitioner`.
The partitioner matters because it determines *co-partitioning*: if two RDDs share a
partitioner and key space, a join between them is a narrow dependency and avoids a
shuffle.
This is the RDD-level ancestor of [bucketing](../../../90-reference/glossary.md#bucketing)
in the DataFrame world.

```python
# RDD-level illustration of the cost of a wide transformation.
pairs = sc.parallelize([("us", 1), ("uk", 2), ("us", 3)])
by_key = pairs.reduceByKey(lambda a, b: a + b)  # map-side combine, then shuffle
by_key.persist()          # reused below, so keep it
print(by_key.count())     # action 1 — computes and caches
print(by_key.collect())   # action 2 — reuses the cache instead of recomputing
```

### Spark source code connection

The abstraction lives in
[`RDD.scala` (Spark 3.5.1)](https://github.com/apache/spark/blob/v3.5.1/core/src/main/scala/org/apache/spark/rdd/RDD.scala).
Read `getPartitions`, `getDependencies`, and `compute` to see the five properties
made concrete, and `iterator`/`computeOrReadCheckpoint` to see how caching and
checkpointing intercept `compute()`.
Specialized subclasses such as `MapPartitionsRDD` and `ShuffledRDD` implement
these methods for narrow and wide operations respectively.

### Production usage

Direct RDD use in modern pipelines is the exception, reserved for cases the
structured APIs do not cover well:

- Custom, record-level logic that does not map onto DataFrame expressions.
- Integrating with libraries whose interface is RDD-based (parts of GraphX,
  older MLlib code).
- Fine-grained control over partitioning or custom partitioners.

For the overwhelming majority of ETL and analytics work, you should use
DataFrames and let Catalyst optimize; dropping to RDDs discards that optimization
(see [Section 5](#5-why-rdd-was-not-enough)).

### Performance considerations

- **Partition count is a first-order knob.** Too few partitions underuse the
  cluster and risk out-of-memory tasks; too many create scheduling overhead and
  tiny tasks.
- **Persisting matters for reuse.** An RDD used more than once should be cached or
  it is recomputed from lineage each time an
  [action](../../../90-reference/glossary.md#action) touches it.
- **Wide transformations are the cost.** `reduceByKey` combines on the map side
  before shuffling; `groupByKey` does not. Preferring the former is a classic RDD
  optimization that Catalyst now applies for you on DataFrames.

### Common mistakes

- Using `groupByKey` where `reduceByKey` (map-side combine) would move far less
  data.
- Forgetting to persist an RDD reused across multiple actions, silently paying for
  full recomputation each time.
- Building enormous lineages in a loop without `checkpoint()`, then hitting slow
  recovery or stack-overflow errors on serialization.
- Assuming an RDD "holds" its data — it holds a recipe; the data exists only while
  a task runs or while the RDD is explicitly cached.

### Spark UI connection

RDD-level work appears under the **Jobs** and **Stages** tabs.
Each stage's DAG visualization shows the chain of RDDs; a stage boundary marks a
wide dependency (a shuffle).
The **Storage** tab lists RDDs you have persisted, their storage level, and how
much of each is cached in memory versus spilled to disk.

### Interview insight

> **Interview Insight**
> A frequent question is "Where does an RDD store its data?" The precise answer:
> it generally does not — it stores partitions, dependencies, and a `compute()`
> function (its lineage). Data is materialized transiently while a task runs, and
> retained only if you cache or checkpoint. Saying this correctly signals that you
> understand lazy evaluation and lineage rather than picturing an RDD as an
> in-memory array.

---

## 5. Why RDD was not enough

The RDD is powerful precisely because it is general: it can hold any JVM object
and run any function.
That generality is also its ceiling.
Because Spark cannot see inside your functions or your data, it cannot optimize
them. This section catalogs the specific gaps that motivated the structured APIs.

### Opaque lambdas

When you write `rdd.map(x => transform(x))`, Spark receives a compiled function
object.
It cannot inspect `transform` to learn which fields it reads or whether it is a
filter in disguise.

Consequently, Spark cannot:

- Reorder a `filter` to run before an expensive upstream step.
- Prune columns the function never touches.
- Combine adjacent operations into a single pass at the planning level.

The engine must run exactly the steps you wrote, in the order you wrote them.
An optimizer needs a *declarative* description of intent, and a lambda is the
opposite: an imperative black box.

### No schema

An RDD is a collection of untyped objects from Spark's point of view.
Without a schema, Spark does not know the columns, their types, or their
nullability.
It cannot lay records out in a compact columnar or binary form, cannot validate a
query before running it, and cannot expose the data to a SQL interface.
Schema is the prerequisite for every subsequent optimization.

### Serialization cost

Moving RDD records between executors (during a shuffle) or to and from cache
requires serializing arbitrary JVM objects.
Default Java serialization is slow and produces large payloads;
[Kryo](https://spark.apache.org/docs/3.5.1/tuning.html#data-serialization) is
faster but still serializes whole objects with type metadata.
Because the engine does not understand the data's structure, it cannot serialize
just the bytes that matter — it must serialize the object graph.

### Object (JVM) overhead

Storing data as JVM objects is memory-hungry.
A single `String` or a boxed `java.lang.Integer` carries object headers, padding,
and pointer indirection, so a dataset of primitive values can occupy several
times the size of its raw bytes.
At scale this inflates memory pressure, triggers more garbage collection, and
reduces how much of the working set fits in memory.
This overhead is the direct motivation for
[Tungsten](../../../90-reference/glossary.md#tungsten)'s off-heap binary rows,
covered in [Section 9](#9-physical-plan).

### Optimizer limitations

Taken together, opaque functions and missing schema mean there is simply no
material for an optimizer to work with.
The RDD API offers manual optimizations — `reduceByKey` over `groupByKey`,
explicit partitioners, broadcast variables — but each is the *programmer's*
responsibility.
There is no component that automatically rewrites a suboptimal RDD program into a
better one.

### SQL limitations

Analysts and many engineers express data work in SQL, and countless tools emit
SQL.
An untyped, schema-less RDD cannot back a SQL engine: SQL needs named, typed
columns to resolve identifiers, check types, and plan joins.
Supporting SQL — and the huge ecosystem that speaks it — required an abstraction
that carried a schema and a logical plan.
That abstraction is the DataFrame.

> [!NOTE]
> Every limitation in this section has the same root cause: the engine cannot see
> *what* you are computing, only *how* you told it to compute.
> The structured APIs fix this by having you declare *what*, and letting Catalyst
> decide *how*.

---

## 6. DataFrame

The DataFrame is the API you will use most.
It is where the pipeline in this chapter begins for almost every real job, and
understanding what a DataFrame *is* — and, just as importantly, what it is *not* —
removes most beginner confusion about Spark.

### Definition

A DataFrame is a distributed collection of rows organized into named, typed
columns, represented internally as a
[logical plan](../../../90-reference/glossary.md#logical-plan) over a known
schema.
In Scala, `DataFrame` is a type alias for `Dataset[Row]`: an untyped Dataset whose
element type is the generic `Row`.
In PySpark, `DataFrame` is the primary structured type.

The critical phrase is "represented as a logical plan."
A DataFrame is a *description of a computation*, not a container of results.

### Motivation

The DataFrame exists to give Spark the two things the RDD withheld: a **schema**
and a **declarative plan**.
With those, Spark can optimize your query (via Catalyst) and store rows compactly
(via Tungsten), while you write code at a higher level — `select`, `filter`,
`join`, `groupBy` — instead of hand-managing partitions and lambdas.

### Internal working

#### Schema

Every DataFrame carries a `StructType` schema: an ordered list of fields, each
with a name, a data type, and a nullability flag.
The schema is known at plan-construction time, before any data is read, either
because you specified it or because Spark inferred it from the source (for
example, from Parquet's footer or by sampling JSON).
The schema is what lets Spark resolve column references and check types during
analysis.

#### Logical plan

Each DataFrame operation builds a *tree of logical operators*.
`df.filter(...)` does not filter anything; it returns a new DataFrame wrapping a
`Filter` node whose child is the previous plan.
`df.select(...)` wraps a `Project` node, `df.join(...)` a `Join` node, and so on.
The result is an unresolved logical plan — a description of intent — that will be
analyzed, optimized, and compiled only when an action runs.

#### Declarative API

Because you describe *what* you want rather than *how* to compute it, Spark is
free to choose the how.
This is the same shift that lets a SQL engine pick an index or a join order.
`orders_df.filter(col("amount") > 100).select("id", "amount")` states an intent;
Catalyst decides to read only two columns and to push the filter down to the scan.

#### Catalyst and lazy evaluation

The DataFrame API is [lazy](../../../90-reference/glossary.md#lazy-evaluation).
[Transformations](../../../90-reference/glossary.md#transformation) accumulate into
the logical plan and nothing executes until an
[action](../../../90-reference/glossary.md#action) (`count`, `collect`, `write`,
`show`) triggers
[query execution](../../../90-reference/glossary.md#query-execution).
Laziness is not a convenience; it is a *precondition for optimization*.
Only by seeing the whole plan before running it can Catalyst reorder filters,
prune columns, and fuse operators.
An eager API would have to execute each step as it was called, foreclosing global
rewrites.

Here is the same query in both languages; both build an identical logical plan.

```python
from pyspark.sql import functions as F

orders_df = spark.read.parquet("s3://example-bucket/orders/")
result = (
    orders_df
    .filter(F.col("amount") > 100)
    .groupBy("customer_id")
    .agg(F.sum("amount").alias("total"))
)
# Nothing has executed yet — result is a plan.
result.show()  # this action triggers execution
```

```scala
import org.apache.spark.sql.functions._

val ordersDf = spark.read.parquet("s3://example-bucket/orders/")
val result = ordersDf
  .filter(col("amount") > 100)
  .groupBy("customer_id")
  .agg(sum("amount").as("total"))
// Still just a plan.
result.show()  // action triggers execution
```

#### Why a DataFrame is NOT data

This is the point most worth internalizing.
A DataFrame holds a schema and a logical plan; it does not hold rows.
When you call `orders_df.filter(...)`, no file is read and no row is examined.
The proof is observable: constructing a chain of transformations over a
terabyte-scale table returns instantly, because Spark has only built a small tree
of operators.
Work begins only at the action.

> [!IMPORTANT]
> "A DataFrame is a query, not a table." Everything else about DataFrame behavior
> — laziness, optimization, why `explain()` shows a plan and not results — follows
> from this one fact.

#### DataFrames and Spark SQL are the same engine

A point that surprises many engineers: the DataFrame method API and Spark SQL are
two front ends onto *one* logical plan representation.
`spark.sql("SELECT ...")` parses the SQL text into the same tree of logical
operators that method chains build directly, so both go through identical analysis,
optimization, physical planning, and execution.

```python
orders_df.createOrReplaceTempView("orders")

# These two produce the same optimized plan and the same physical plan.
via_sql = spark.sql("""
    SELECT customer_id, SUM(amount) AS total
    FROM orders WHERE amount > 100 GROUP BY customer_id
""")
via_api = (
    orders_df.filter("amount > 100")
    .groupBy("customer_id")
    .agg(F.sum("amount").alias("total"))
)
```

The practical consequence is freedom: teams can mix SQL and the DataFrame API by
preference or by tool, and analysts' SQL benefits from exactly the same Catalyst
optimizations as engineers' method chains.
It also means you can prototype in SQL and productionize in the DataFrame API (or
vice versa) with no performance difference, because the engine underneath is
identical.

### Spark source code connection

The user-facing class is
[`Dataset.scala` (Spark 3.5.1)](https://github.com/apache/spark/blob/v3.5.1/sql/core/src/main/scala/org/apache/spark/sql/Dataset.scala);
`DataFrame` is the alias `type DataFrame = Dataset[Row]` defined in the
`org.apache.spark.sql` package object.
Logical operators such as `Filter`, `Project`, and `Join` live in
[`basicLogicalOperators.scala`](https://github.com/apache/spark/blob/v3.5.1/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/plans/logical/basicLogicalOperators.scala).
Notice that a `Dataset` holds a `queryExecution` and a `logicalPlan`, not a
collection of rows — the class *is* a handle to a plan.

### Production usage

DataFrames are the default for essentially all production ETL, analytics, and
feature engineering.
They back Spark SQL, so the same logical plans are produced whether a pipeline is
written as method chains or as SQL strings, which lets teams mix both freely.

### Performance considerations

- **Read only what you need.** Because Catalyst prunes columns and pushes down
  predicates, selecting specific columns and filtering early lets Spark read far
  less from columnar sources like Parquet.
- **Prefer built-in functions over UDFs.** Built-ins are visible to Catalyst and
  run in the JVM on the compact row format; a Python UDF is opaque and forces
  per-row serialization to a Python worker (see [Section 10](#10-dataset)).
- **Laziness hides cost until the action.** A slow `show()` is often paying for
  all the transformations declared before it; read the plan, not just the last
  line.

### Common mistakes

- Believing a transformation "ran" because it returned quickly — it only extended
  the plan.
- Sprinkling `count()` or `show()` through a pipeline to "check progress," each of
  which triggers a full execution of everything upstream.
- Using Python UDFs for logic that a built-in expression already covers, which
  silently disables optimization and adds serialization overhead.

### Spark UI connection

DataFrame actions appear under the **SQL / DataFrame** tab, which shows the query
as a plan graph with per-operator metrics (rows output, bytes read, time), and
links each query to the jobs and stages it spawned.
This tab is the fastest way to confirm that a filter was pushed down or that a
join used the strategy you expected.

### Interview insight

> **Interview Insight**
> If asked "What happens when you call `df.filter(...)`?", resist saying "it
> filters the rows." The correct answer is: it returns a new DataFrame whose
> logical plan has a `Filter` node on top; no data is touched until an action
> runs. Interviewers use this to separate people who memorized the API from people
> who understand lazy evaluation.

---

## 7. QueryExecution

When an action fires, the DataFrame's logical plan is handed to
[`QueryExecution`](../../../90-reference/glossary.md#query-execution), the object
that drives the plan through its phases and out the other side as an executable
RDD.
This is the compiler pipeline at the heart of Spark SQL.

### Definition

`QueryExecution` is the workflow that transforms a logical plan into a physical,
runnable plan through a fixed sequence of phases:

```mermaid
flowchart TD
  parsed[Parsed logical plan<br/>unresolved] --> analyzed[Analyzed logical plan<br/>resolved + type-checked]
  analyzed --> optimized[Optimized logical plan<br/>Catalyst rule rewrites]
  optimized --> physical[Physical plan<br/>SparkPlan chosen by strategies]
  physical --> executed["Executed plan<br/>prepared: codegen, exchanges, subqueries"]
```

Each arrow is a transition worth understanding, because `df.explain(mode="extended")`
prints exactly these plans, and reading them is a core debugging skill.

### The phases

#### Parsed logical plan (unresolved)

The starting point is an *unresolved* logical plan.
For a SQL query, the SQL text is parsed into this tree; for the DataFrame API, the
tree was already built by your method calls.
It is "unresolved" because column and table names are still just strings —
`col("amount")` is an `UnresolvedAttribute` that has not yet been tied to a real
column in a real schema.

#### Analyzed logical plan (resolved)

The `Analyzer` resolves the plan against the *catalog* (the registry of tables,
views, and functions) and the schemas of the sources.
It turns `UnresolvedAttribute("amount")` into a concrete, typed reference; checks
that referenced columns exist; validates and coerces types; and expands `*` into
the actual column list.
If you referenced a column that does not exist, this is the phase that raises
`AnalysisException` — before any data is read.

#### Optimized logical plan

The analyzed plan is handed to the Catalyst optimizer, which applies rule-based
rewrites (and, when statistics are available, cost-based choices) to produce a
semantically identical but cheaper plan.
Filters move closer to the scan, unused columns are pruned, constant expressions
are folded, and so on.
[Section 8](#8-catalyst) covers these rules in detail.
The output is still a *logical* plan — it says what to compute, not yet which
physical operators to use.

#### Physical plan

Now Catalyst's *planner* converts the optimized logical plan into one or more
candidate [physical plans](../../../90-reference/glossary.md#physical-plan) by
applying **strategies**.
A logical `Join` becomes a concrete physical operator — a `BroadcastHashJoinExec`
or a `SortMergeJoinExec` — depending on statistics and configuration.
A logical `Aggregate` becomes a `HashAggregateExec`.
Spark selects among candidates (using cost where available) and picks one physical
plan built from `SparkPlan` nodes.

#### Executed plan (prepared)

The chosen physical plan is *prepared* for execution: a set of preparation rules
insert `Exchange` (shuffle) and `Sort` nodes where the plan's distribution
requirements demand them, plan any subqueries, reuse identical exchanges, and
apply whole-stage code generation.
The result is the executed plan — the one whose `doExecute()`
([Section 9](#9-physical-plan)) yields the
[`RDD[InternalRow]`](../../../90-reference/glossary.md#internalrow).

### Internal working: how to see it

```python
result.explain(mode="extended")
```

```text
== Parsed Logical Plan ==
'Aggregate ['customer_id], ['customer_id, sum('amount) AS total]
+- 'Filter ('amount > 100)
   +- 'UnresolvedRelation [orders]

== Analyzed Logical Plan ==
customer_id: string, total: double
Aggregate [customer_id#12], [customer_id#12, sum(amount#15) AS total#30]
+- Filter (amount#15 > 100.0)
   +- Relation orders[...] parquet

== Optimized Logical Plan ==
Aggregate [customer_id#12], [customer_id#12, sum(amount#15) AS total#30]
+- Project [customer_id#12, amount#15]
   +- Filter (isnotnull(amount#15) AND (amount#15 > 100.0))
      +- Relation orders[...] parquet

== Physical Plan ==
*(2) HashAggregate(keys=[customer_id#12], functions=[sum(amount#15)])
+- Exchange hashpartitioning(customer_id#12, 200)
   +- *(1) HashAggregate(keys=[customer_id#12], functions=[partial_sum(amount#15)])
      +- *(1) Project [customer_id#12, amount#15]
         +- *(1) Filter (isnotnull(amount#15) AND (amount#15 > 100.0))
            +- *(1) ColumnarToRow
               +- FileScan parquet orders[customer_id#12,amount#15] ...
```

Three things in that output tell the whole story of this chapter:

- The optimizer **added a `Project`** that reads only `customer_id` and `amount`
  (column pruning) and pushed an `isnotnull` filter into the scan (predicate
  pushdown).
- The physical plan **split the aggregation in two** around an `Exchange`: a
  `partial_sum` before the shuffle and a final `sum` after it (partial
  aggregation, [Section 11](#11-shuffle)).
- The `*(1)` / `*(2)` markers denote whole-stage codegen groups
  ([Section 9](#9-physical-plan)).

### Spark source code connection

The driver of all this is
[`QueryExecution.scala` (Spark 3.5.1)](https://github.com/apache/spark/blob/v3.5.1/sql/core/src/main/scala/org/apache/spark/sql/execution/QueryExecution.scala).
Its `analyzed`, `optimizedPlan`, `sparkPlan`, and `executedPlan` lazy vals are
exactly the phases above, and `toRdd` is where the executed plan becomes an RDD.
Analysis lives in
[`Analyzer.scala`](https://github.com/apache/spark/blob/v3.5.1/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/analysis/Analyzer.scala).

### Production usage, performance, and mistakes

- **Reading plans is the core diagnostic skill.** Most "why is this slow?"
  investigations start with `explain(mode="extended")` or the SQL tab, looking for
  unexpected `Exchange` nodes or the wrong join operator.
- **Analysis failures are cheap and early.** A misspelled column fails at analysis
  before a cluster-hour is spent; treat `AnalysisException` as a fast feedback
  loop, not an inconvenience.
- **A common mistake** is reading only the physical plan. The optimized logical
  plan often reveals *why* the physical plan looks as it does (for example, a
  filter that could not be pushed down because it wraps a nondeterministic UDF).

### Interview insight

> **Interview Insight**
> Be able to name the phases in order — parsed, analyzed, optimized, physical,
> executed — and say what changes at each. A strong follow-up answer notes that
> the RDD does not exist until after the physical/executed plan, which is why
> `explain()` shows plans, not runtime metrics.

---

## 8. Catalyst

[Catalyst](../../../90-reference/glossary.md#catalyst) is the optimizer that makes
the DataFrame API worth using.
It is why declarative code can beat hand-tuned RDD code: Catalyst applies, for
free and every time, the rewrites an expert would apply by hand.

### Definition

Catalyst is Spark's extensible query optimizer.
It represents plans and expressions as trees and applies **rules** — functions
from tree to tree — to rewrite a plan into a cheaper, semantically equivalent one.
It operates in two broad regimes: *logical optimization* (rewriting the logical
plan) and *physical planning* (choosing physical operators via strategies).

### Motivation

An optimizer exists so that the way you *wrote* a query does not dictate how
*fast* it runs.
Two people expressing the same intent differently should get comparable
performance, and the engine — which can see the schema, statistics, and the whole
plan — is better positioned than the author to choose filter order, column
pruning, and join strategy.

### Internal working

#### Logical optimization

Catalyst's logical rules run to a fixed point (repeatedly until the plan stops
changing).
The important families, each with its *why*:

##### Predicate pushdown

Move filters as close to the data source as possible, ideally *into* the scan.

- **Why:** the earlier you discard rows, the less data every downstream operator —
  and especially a shuffle — must handle. For sources like Parquet, pushed
  predicates skip whole row groups via footer statistics, so you read less from
  storage in the first place.

##### Column pruning

Read and carry only the columns the query actually uses.

- **Why:** columnar formats can read a subset of columns without touching the
  rest. Pruning cuts I/O and shrinks every row that flows through the plan and
  across the network.

##### Projection collapsing

Merge adjacent `Project` operators into one.

- **Why:** fewer operators means fewer passes over the data and simpler generated
  code; two consecutive projections can always be computed in a single step.

##### Constant folding

Evaluate constant expressions once, at planning time.

- **Why:** computing `1 + 2` or `upper("us")` per row is wasted work; folding it
  to a literal removes that cost from every one of billions of rows.

##### Join strategy selection

Although the final operator is chosen during physical planning, Catalyst's logical
phase reorders joins and propagates constraints so the planner can pick well.

- **Why:** join order and strategy dominate the cost of analytical queries; a
  broadcast of a small dimension table can eliminate a shuffle entirely
  ([Section 11](#11-shuffle)).

The effect of these rules is visible in the `explain()` output in
[Section 7](#7-queryexecution): the added `Project`, the `isnotnull` pushed into
the scan, and the two-phase aggregate are all Catalyst's work.

#### Physical planning

After logical optimization, `SparkPlanner` applies **strategies** that map logical
operators to physical ones.
A logical `Join` might become:

| Physical operator | Chosen when |
| --- | --- |
| `BroadcastHashJoinExec` | One side is small enough to broadcast (below `spark.sql.autoBroadcastJoinThreshold`, default 10 MiB) |
| `SortMergeJoinExec` | Both sides are large; the default for big-to-big joins |
| `ShuffledHashJoinExec` | One side fits in memory per partition and config enables it |

Cost-based optimization (CBO) refines these choices using table and column
statistics gathered by `ANALYZE TABLE`, most notably for join reordering.

#### The tree and rule model

Everything Catalyst does rests on one idea: a plan is a *tree*, and an optimization
is a *rule* that transforms a tree into another tree.
A `Rule[LogicalPlan]` pattern-matches on node shapes and rewrites them; the
optimizer groups rules into *batches* and runs each batch to a fixed point.
This design is why Catalyst is *extensible*: because rules are ordinary functions
over trees, you can register your own via `spark.experimental.extraOptimizations` or
a `SparkSessionExtensions`, and they compose with the built-in rules.
The same tree-and-rule machinery represents *expressions* (like `a + b > 10`), so
constant folding and null propagation are just rules over expression trees.

#### Cost-based optimization in depth

Rule-based optimization always fires; cost-based optimization only helps when it has
data to reason about.
CBO uses statistics — row counts, distinct counts, min/max, null counts — stored in
the catalog and gathered with:

```sql
ANALYZE TABLE orders COMPUTE STATISTICS FOR COLUMNS customer_id, amount;
```

With those numbers, CBO estimates the size of intermediate results and reorders
multi-way joins so that the smallest intermediate results are produced first, and it
identifies broadcast candidates reliably.
Without statistics, Spark falls back to heuristics and can pick a poor join order,
which is a frequent, quiet cause of slow production queries after data volumes grow.

#### Relationship to AQE

CBO reasons *before* execution using stored statistics, which can be stale or
missing.
[Adaptive Query Execution](../../../90-reference/glossary.md#adaptive-query-execution-aqe)
complements it by re-optimizing *during* execution using the *actual* sizes observed
at each shuffle boundary.
The two are layers of the same idea — choose the cheapest plan — applied at different
times: CBO at compile time from estimates, AQE at run time from measurements.
AQE is why a plan can start as a sort-merge join and finish as a broadcast join.

### Spark source code connection

Logical rules live in
[`Optimizer.scala` (Spark 3.5.1)](https://github.com/apache/spark/blob/v3.5.1/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/optimizer/Optimizer.scala),
where you can read rules such as `PushDownPredicates`, `ColumnPruning`, and
`ConstantFolding` by name.
Physical strategies live in
[`SparkStrategies.scala`](https://github.com/apache/spark/blob/v3.5.1/sql/core/src/main/scala/org/apache/spark/sql/execution/SparkStrategies.scala).
The foundational tree/rule machinery is `TreeNode` and `Rule`, which is what makes
Catalyst *extensible* — you can register custom rules.

### Production usage

- **Statistics unlock better plans.** Running `ANALYZE TABLE ... COMPUTE STATISTICS`
  lets CBO reorder joins and pick broadcast candidates correctly; stale or missing
  stats are a common cause of a bad plan in production.
- **Filter and select early.** Writing queries so filters and column selections
  appear early makes the optimizer's job easier and the intent clearer, even
  though Catalyst can often move them for you.

### Performance considerations and common mistakes

- **UDFs are optimization barriers.** Catalyst cannot see inside a UDF, so it
  cannot push a filter through it or fold its inputs. Prefer built-in expressions;
  reserve UDFs for logic that genuinely cannot be expressed otherwise.
- **`explain()` is your verification tool.** After tuning, confirm the rewrite you
  expected actually happened rather than assuming it did.
- **Nondeterministic expressions block pushdown.** A filter that depends on `rand()`
  or a nondeterministic UDF cannot be reordered safely, so it stays where you put
  it.

### Spark UI connection

The **SQL tab**'s plan graph is Catalyst's output made visible.
Each node shows the physical operator Catalyst chose and its metrics; an
`Exchange` node is where a shuffle was inserted, and the join node's name tells you
which strategy won.

### Interview insight

> **Interview Insight**
> The one-line summary interviewers want is "Catalyst plans; it never touches
> data." Then give a concrete rule and its reason — predicate pushdown reduces the
> rows a shuffle must move — to show you understand *why* the optimization matters,
> not just that it exists.

---

## 9. Physical plan

The physical plan is where the abstract meets the concrete: it is the last stop
before your query becomes an RDD and enters the Module 1 runtime.
This section explains the transition
`Physical Plan → SparkPlan.doExecute() → RDD[InternalRow]`, the row formats that
travel through it, and how Tungsten removes interpretation overhead.

### Definition

A physical plan is a tree of
[`SparkPlan`](../../../90-reference/glossary.md#physical-plan) nodes, each of which
knows how to *execute* itself by producing an RDD of rows.
Where a logical operator says "join these two relations," a physical operator says
"broadcast the right side and probe it with a hash table."

### SparkPlan

`SparkPlan` is the base class of every physical operator (`FileSourceScanExec`,
`FilterExec`, `HashAggregateExec`, `SortMergeJoinExec`, `ShuffleExchangeExec`, and
so on).
Two members matter most:

- `doExecute(): RDD[InternalRow]` — produces the RDD that computes this operator's
  output.
- `outputPartitioning` and `requiredChildDistribution` — declare how this
  operator's output is partitioned and how it needs its children partitioned.
  The mismatch between "required" and "produced" is exactly what forces Spark to
  insert an `Exchange` (a shuffle) during preparation.

### SparkPlan.doExecute() and the creation of RDDs

This is the pivotal transition of the whole chapter.
Calling `doExecute()` on the root of the physical plan recursively calls
`doExecute()` down the tree, and each operator wraps its children's RDDs in a new
RDD that applies its logic.
The result is a single
[`RDD[InternalRow]`](../../../90-reference/glossary.md#internalrow) whose lineage
mirrors the physical plan.

```text
Physical Plan (tree of SparkPlan)
  ↓  root.execute() → doExecute() recursively
RDD[InternalRow]  (lineage mirrors the plan; shuffles appear as ShuffledRDD)
  ↓  handed to the runtime
DAGScheduler → TaskScheduler → Tasks → Executors
```

This is why "Spark still uses RDDs internally" is not a historical accident: the
RDD is the *execution substrate*.
The DataFrame API is a compiler that emits RDD code; the schedulers only ever run
RDDs.
An `Exchange` node's `doExecute()` produces a `ShuffledRDD`, which is precisely the
wide dependency that the [DAG scheduler](../../../90-reference/glossary.md#dag-scheduler)
splits into stages.

### InternalRow

The rows flowing through physical operators are not your language objects; they are
[`InternalRow`](../../../90-reference/glossary.md#internalrow) instances.
`InternalRow` is Spark SQL's internal representation of a row: a compact, ordered
set of fields addressed by ordinal rather than by name, holding values in Spark's
internal types (for example, a `UTF8String` for strings and a `long` count of days
for a date).
Operating on ordinals and internal types — rather than on `Row` objects with
boxed values — is what makes the engine fast.

### UnsafeRow

[`UnsafeRow`](../../../90-reference/glossary.md#unsaferow) is the high-performance
implementation of `InternalRow` and the centerpiece of the
[Tungsten](../../../90-reference/glossary.md#tungsten) engine.
It stores a row as a single contiguous region of memory, laid out as a
fixed-length section (null-tracking bitset plus fixed-width fields and pointers)
followed by a variable-length section for things like strings.

Its advantages follow directly from that layout:

- **No per-field objects**, so far less garbage-collection pressure than boxed JVM
  objects.
- **Cache-friendly**, because a whole row is contiguous in memory.
- **Cheap to serialize**, because the in-memory bytes *are* the wire format — a
  shuffle can copy the row's bytes directly instead of serializing an object
  graph, which is the concrete fix for the RDD serialization cost in
  [Section 5](#5-why-rdd-was-not-enough).
- **Off-heap capable**, so Spark can manage this memory explicitly and sidestep
  the JVM heap and its collector.

```mermaid
flowchart LR
  ir["InternalRow<br/>(interface: fields by ordinal)"] --> ur["UnsafeRow<br/>(contiguous bytes:<br/>null bits + fixed + variable)"]
```

### Whole-stage code generation

Even with compact rows, a naive engine spends most of its time in the *interpreter*
— walking the operator tree and making a virtual call per row per operator.
Tungsten's **whole-stage code generation** (WSCG), introduced in Spark 2.0, fuses a
chain of operators within a stage into a *single generated Java function* that
loops over rows, inlining filters, projections, and aggregations.

- **Definition:** WSCG compiles a subtree of physical operators into one function,
  eliminating per-operator virtual calls and materialization of intermediate rows.
- **Motivation:** it makes Spark's generated code resemble what a competent
  engineer would hand-write for that specific query, closing the gap with
  purpose-built systems.
- **How you see it:** the `*` and `*(n)` markers in `explain()` output mark
  operators fused into codegen group `n`. An operator without a `*` did not
  participate in codegen (some, like certain scans or `Exchange`, are boundaries).

Conceptually, WSCG turns a tree of operators like `Filter → Project` into a single
loop instead of two chained iterators:

```text
// Interpreted (per row, per operator: virtual calls + intermediate rows)
for row in scan:            # one call
    if filter(row):         # another call, boundary crossed
        emit(project(row))  # another call

// Whole-stage codegen (one fused function, no intermediate rows)
for row in scan:
    if row.amount > 100:            # inlined filter
        output(row.customer_id, row.amount)  # inlined projection
```

The generated code operates directly on `UnsafeRow` byte offsets, so there are no
boxed values and no per-operator dispatch — which is the concrete reason a tuned
DataFrame stage approaches hand-written performance.

#### Tungsten memory management

Tungsten does not only choose a compact row format; it also manages memory
explicitly rather than deferring to the JVM heap and its garbage collector.
It can allocate off-heap regions and address them with raw offsets, and its
operators (hash aggregate, sort, shuffle) are designed to *spill* to disk gracefully
when they exceed their memory budget instead of failing.
Understanding this makes two production behaviors legible: high garbage-collection
time in the Executors tab signals objects escaping the Tungsten fast path (often
UDFs), and "spill" metrics on a stage signal an operator that exceeded its memory
budget and paged to disk.

### Spark source code connection

- [`SparkPlan.scala` (Spark 3.5.1)](https://github.com/apache/spark/blob/v3.5.1/sql/core/src/main/scala/org/apache/spark/sql/execution/SparkPlan.scala)
  defines `execute()`/`doExecute()` and the distribution/partitioning contracts.
- [`UnsafeRow.java` (Spark 3.5.1)](https://github.com/apache/spark/blob/v3.5.1/sql/catalyst/src/main/java/org/apache/spark/sql/catalyst/expressions/UnsafeRow.java)
  is the binary row implementation.
- [`WholeStageCodegenExec.scala`](https://github.com/apache/spark/blob/v3.5.1/sql/core/src/main/scala/org/apache/spark/sql/execution/WholeStageCodegenExec.scala)
  implements operator fusion; `debugCodegen()` prints the generated source.

### Production usage, performance, and mistakes

- **Codegen wants tidy plans.** Extremely wide schemas or very large generated
  methods can exceed the JVM's 64 KB method-size limit; Spark falls back to the
  interpreted path and logs it. Selecting fewer columns keeps codegen effective.
- **UDFs break the fused loop.** A Python UDF forces a boundary out of the
  generated code and into a separate process, one of the strongest reasons to
  prefer built-ins.
- **Common mistake:** attributing a slow stage to "Spark being slow" when the
  physical plan shows a missing `*` (codegen fell back) or an unexpected
  `Exchange`. The plan usually names the culprit.

### Interview insight

> **Interview Insight**
> A staff-level answer connects three facts: the physical plan's `doExecute()`
> produces an `RDD[InternalRow]`; those rows are `UnsafeRow` bytes; and
> whole-stage codegen fuses operators so there is no per-row interpreter overhead.
> That chain explains *why* DataFrames outperform hand-written RDD code.

---

## 10. Dataset

The [Dataset](../../../90-reference/glossary.md#dataset) API is the JVM's answer to
a real weakness of DataFrames: they are not type-checked at compile time.
Understanding Datasets — and why they do not exist in PySpark — completes the
picture of the three APIs.

### Definition

A Dataset is a strongly typed, distributed collection of objects of a known type
`T`, backed by the same Catalyst plan and Tungsten execution as a DataFrame.
In Scala, `Dataset[T]` gives you compile-time types; `DataFrame` is the special
case `Dataset[Row]`, where `Row` is dynamically typed.

### Motivation

A DataFrame catches a wrong column name or type only at run time, during analysis.
For large codebases, catching such errors at *compile* time — the moment you write
`ds.map(o => o.amont)` and the compiler rejects the typo — is a significant
reliability win.
The Dataset API restores that safety without abandoning Catalyst.

### Internal working: encoders

The bridge between your JVM objects and Spark's internal binary rows is the
[encoder](../../../90-reference/glossary.md#encoder).

- **Definition:** an `Encoder[T]` knows how to convert a JVM object of type `T` to
  an [`UnsafeRow`](../../../90-reference/glossary.md#unsaferow) and back, and it
  carries the schema of `T`.
- **Why it matters:** encoders are what let Datasets keep Tungsten's compact format
  and Catalyst's optimizations. Unlike Java/Kryo serialization, an encoder is
  generated for the specific type and produces the internal row format directly, so
  it is fast and the result is optimizer-visible.
- **How:** for Scala case classes and Java beans, Spark derives encoders
  automatically (`import spark.implicits._` in Scala); for common types they are
  built in.

```scala
import spark.implicits._

case class Order(customerId: String, amount: Double)

val orders: Dataset[Order] = spark.read.parquet("s3://example-bucket/orders/").as[Order]

// Compile-time checked: a wrong field name fails to compile.
val big: Dataset[Order] = orders.filter(_.amount > 100)
```

### Compile-time safety, and the trade-off

Typed transformations come with a caveat that senior engineers should know.
When you use a *lambda* transformation like `ds.filter(o => o.amount > 100)`, the
predicate is opaque JVM code — Catalyst cannot see inside it, just as with RDD
lambdas.
So typed lambda operations can lose some optimizations (such as pushing the filter
into the scan) that the equivalent *column expression* `df.filter($"amount" > 100)`
would keep.
The practical guidance: use typed lambdas for safety and clarity where it matters,
but prefer column expressions on hot paths so Catalyst can optimize.

### Scala and Java

The typed Dataset API is available in Scala and Java, the statically typed JVM
languages where a compiler can enforce `T`.
Scala uses `spark.implicits._` for automatic encoders and case classes; Java uses
`Encoders.bean(MyBean.class)` and Java beans.

```java
// Java: an explicit bean encoder gives the same typed, optimized Dataset.
Encoder<Order> orderEncoder = Encoders.bean(Order.class);
Dataset<Order> orders = spark.read()
    .parquet("s3://example-bucket/orders/")
    .as(orderEncoder);

Dataset<Order> big = orders.filter((FilterFunction<Order>) o -> o.getAmount() > 100);
```

Under the hood, the encoder for a type is compiled once into code that reads and
writes that type's fields at fixed offsets in an
[`UnsafeRow`](../../../90-reference/glossary.md#unsaferow).
This is fundamentally different from generic serialization: there is no reflection
per record and no type metadata on the wire, which is why encoder-backed Datasets
keep Tungsten's speed while giving you typed objects at the API boundary.
The encoder also *is* the schema — Spark derives the `StructType` from `T`, so a
`Dataset[Order]` knows its columns without you declaring them separately.

### Why PySpark has no Dataset

This question is a favorite in interviews, and the answer is principled, not
incidental:

- **Python is dynamically typed.** There is no compile step at which a `Dataset[T]`
  could enforce `T`, so the primary benefit — compile-time safety — cannot exist.
- **The encoder story is different.** The value of an encoder is producing the JVM
  internal row format directly. Python objects live outside the JVM, so a typed
  Python Dataset would require crossing the Python/JVM boundary per object,
  defeating the purpose.
- **PySpark already has the optimized path.** For DataFrame and SQL operations,
  PySpark builds the same Catalyst plan and executes in the JVM on `UnsafeRow`s;
  Python only orchestrates. The typed API would add cost without adding safety.

Therefore PySpark exposes `DataFrame` (equivalent to `Dataset[Row]`) and not a
typed Dataset — and this is the right design, not a missing feature.

> [!NOTE]
> This is also why plain Python UDFs are comparatively expensive: they *do* cross
> the Python/JVM boundary per row. Arrow-based pandas UDFs mitigate this by moving
> batches of columnar data across the boundary instead of row-by-row.

### Spark source code connection

Encoders are defined in
[`Encoders.scala`](https://github.com/apache/spark/blob/v3.5.1/sql/core/src/main/scala/org/apache/spark/sql/Encoders.scala)
and implemented by
[`ExpressionEncoder.scala`](https://github.com/apache/spark/blob/v3.5.1/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/encoders/ExpressionEncoder.scala),
which generates the object-to-`UnsafeRow` conversion.

### Interview insight

> **Interview Insight**
> "Why is there no Dataset in PySpark?" Answer with the principle: the Dataset's
> value is compile-time type safety enforced by encoders on the JVM, and neither
> compile-time types nor JVM-native objects exist in Python — so PySpark uses the
> already-optimized DataFrame instead.

---

## 11. Shuffle

Almost every hard Spark performance problem is, at bottom, a
[shuffle](../../../90-reference/glossary.md#shuffle) problem.
Having followed the pipeline from code to RDD, we now examine the single most
expensive thing that pipeline can do: move data across the cluster.

### Definition

A shuffle is the redistribution of data across partitions — and therefore across
executors and the network — so that records which must be processed together (for
example, all rows with the same key) end up in the same partition.
It is the physical manifestation of a
[wide dependency](../../../90-reference/glossary.md#wide-dependency) and always
creates a [stage](../../../90-reference/glossary.md#stage) boundary.

### Why shuffle exists

Data in Spark is partitioned across the cluster with no global guarantee that
related rows are colocated.
Any operation whose result for one key depends on rows that may live in *many*
partitions must first bring those rows together.
There is no way to compute a correct grouped result or a correct join across
arbitrary partitioning without moving data — so the shuffle is not an
inefficiency to be eliminated but a fundamental cost to be *minimized*.

### Internal working

A shuffle has a write side and a read side, separated by a stage boundary.

```mermaid
flowchart LR
  subgraph MapStage["Map stage (write)"]
    m0[Task 0] --> f0[(Shuffle files<br/>partitioned by key)]
    m1[Task 1] --> f1[(Shuffle files)]
  end
  f0 --> r0
  f1 --> r0
  f0 --> r1
  f1 --> r1
  subgraph ReduceStage["Reduce stage (read)"]
    r0[Task 0<br/>fetches its key range]
    r1[Task 1<br/>fetches its key range]
  end
```

- **Map (write) side:** each task partitions its output by the shuffle key
  (typically `hashPartitioning`), sorts or buffers as needed, and writes the
  results to local disk as shuffle files, one logical bucket per reduce partition.
- **Reduce (read) side:** each reduce task fetches, over the network, the bucket
  destined for it from *every* map task, then merges those pieces to process its
  key range.

The all-to-all fetch is why shuffle cost scales with data volume, partition count,
and network throughput, and why it hits disk on both sides.
The number of reduce partitions defaults to `spark.sql.shuffle.partitions`
(200 unless AQE coalesces it).

#### Sort-based shuffle, the shuffle service, and spill

Modern Spark uses *sort-based shuffle*: each map task writes a single data file (its
records sorted/partitioned by reduce partition) plus a small index file, rather than
one file per reducer.

- **Why:** with `m` map tasks and `r` reducers, a naive hash shuffle creates
  `m × r` files; sort-based shuffle creates `2m`, which is what makes shuffle scale
  to large partition counts without exhausting file handles.
- **External shuffle service:** shuffle files must outlive the map task's executor so
  reducers can still fetch them if that executor is busy or is removed by dynamic
  allocation. The external shuffle service, a long-lived process on each worker,
  serves these files independently of executor lifetime.
- **Spill:** if a map task's sort buffer or a reduce task's aggregation map exceeds
  its memory budget, Tungsten spills sorted runs to disk and merges them. Spill is
  correct but slow; "spill (memory)" and "spill (disk)" metrics on a stage are a
  direct signal to increase memory or reduce per-task data.

### Why groupBy requires shuffle

To compute an aggregate per key, every row for a given key must reach the same
task.
Since equal keys can start in different partitions, Spark must repartition by the
grouping key — a shuffle.

### Why joins require shuffle

To join two datasets on a key, rows with equal keys from *both* sides must meet in
the same task.
Unless one side is broadcast or both sides are already co-partitioned on the key
(for example, via bucketing), Spark shuffles both sides by the join key so
matching keys land together.

### Reducing shuffle

The engine and the engineer share a toolbox for cutting shuffle cost.

#### Partial (map-side) aggregation

For associative/commutative aggregations, Spark combines values *locally* on each
map task before shuffling, so only partial results cross the network.

- **Why it helps:** summing a million rows down to one partial sum per key per task
  means the shuffle moves a handful of rows per key instead of a million. This is
  the two-phase `partial_sum` then `sum` you saw in the `explain()` output in
  [Section 7](#7-queryexecution), and it is why DataFrame `groupBy().sum()` behaves
  like RDD `reduceByKey`, not `groupByKey`.

#### Broadcast joins

When one side of a join is small, Spark sends a full copy to every executor and
joins locally, with no shuffle of the large side.

- **Config:** `spark.sql.autoBroadcastJoinThreshold` (default 10 MiB, Spark 3.x)
  controls automatic broadcast; a `broadcast()` hint forces it.

```python
from pyspark.sql import functions as F

joined = large_orders_df.join(
    F.broadcast(small_customers_df),
    on="customer_id",
    how="inner",
)
```

> **Performance note**
> Broadcasting the smaller side avoids a shuffle when it fits within
> `spark.sql.autoBroadcastJoinThreshold` (default 10 MiB, Spark 3.x). Broadcasting
> a table that is too large instead causes driver and executor memory pressure —
> broadcast deliberately, not reflexively.

#### Bucketing

[Bucketing](../../../90-reference/glossary.md#bucketing) pre-partitions a table on
disk by a column into a fixed number of buckets.

- **Why it helps:** two tables bucketed the same way on the join key are already
  co-partitioned, so a join between them can skip the shuffle entirely. The cost is
  paid once at write time instead of on every read.

Broadcast and bucketing solve the same problem — avoid shuffling the large side —
but at different times and scales.
Broadcast works when one side is *small* and needs no pre-planning, but it re-sends
that side on every run and fails if the side grows past the threshold.
Bucketing works for *large-to-large* joins and pays its cost once at write time, but
it requires you to design the table layout up front and to keep the bucket count and
key stable.
As a rule: broadcast a small dimension; bucket a large fact table you join on the
same key repeatedly.

#### Adaptive Query Execution (AQE)

[AQE](../../../90-reference/glossary.md#adaptive-query-execution-aqe) re-optimizes
the plan at run time using actual shuffle statistics.

- **Coalescing shuffle partitions:** collapses the default 200 partitions down to a
  number that fits the real data volume, avoiding many tiny tasks.
- **Switching join strategies:** promotes a planned sort-merge join to a broadcast
  join when a side turns out to be small.
- **Skew handling:** splits oversized shuffle partitions into smaller ones so one
  hot key does not become one slow task.
- **Config:** `spark.sql.adaptive.enabled` — default `true` since Spark 3.2.

### Data skew

[Data skew](../../../90-reference/glossary.md#data-skew) is the failure mode where
one key (or a few) holds a disproportionate share of the rows, so after the shuffle
one partition — and thus one task — does most of the work while the rest sit idle.

- **Why more executors do not help:** a single oversized partition still runs as
  one task on one core. Adding executors adds idle slots, not speed, for that task.
- **Fixes:** enable AQE skew handling; *salt* the hot key (append a random suffix to
  split it across partitions, then aggregate in two passes); broadcast the small
  side to remove the shuffle; or repartition on a better key.

Salting is the manual fallback when AQE cannot handle the skew — for example, a
skewed aggregation key. The idea is to spread one hot key across `N` synthetic keys,
aggregate partially, then combine:

```python
from pyspark.sql import functions as F

SALT = 16
salted = (
    events
    .withColumn("salt", (F.rand() * SALT).cast("int"))
    .groupBy("customer_id", "salt")     # hot key now split across 16 partitions
    .agg(F.sum("amount").alias("partial"))
)
result = (
    salted
    .groupBy("customer_id")             # combine the 16 partials per key
    .agg(F.sum("partial").alias("total"))
)
```

The first aggregation spreads the load; the second is tiny (at most `N` rows per
key), so no single task is overwhelmed.

> **Production Insight**
> The default of 200 shuffle partitions is a starting point, not a law. On large
> jobs it produces oversized partitions; on tiny jobs, hundreds of near-empty
> tasks. Let AQE coalesce them, or set `spark.sql.shuffle.partitions` deliberately
> based on data volume.

### Spark source code connection

The shuffle operator is
[`ShuffleExchangeExec.scala` (Spark 3.5.1)](https://github.com/apache/spark/blob/v3.5.1/sql/core/src/main/scala/org/apache/spark/sql/execution/exchange/ShuffleExchangeExec.scala);
physical joins are
[`BroadcastHashJoinExec.scala`](https://github.com/apache/spark/blob/v3.5.1/sql/core/src/main/scala/org/apache/spark/sql/execution/joins/BroadcastHashJoinExec.scala)
and
[`SortMergeJoinExec.scala`](https://github.com/apache/spark/blob/v3.5.1/sql/core/src/main/scala/org/apache/spark/sql/execution/joins/SortMergeJoinExec.scala);
two-phase aggregation is in
[`HashAggregateExec.scala`](https://github.com/apache/spark/blob/v3.5.1/sql/core/src/main/scala/org/apache/spark/sql/execution/aggregate/HashAggregateExec.scala).

### Interview insight

> **Interview Insight**
> Expect a follow-up on *why* wide transformations force a shuffle. Tie your answer
> back to stage boundaries: a wide dependency means a child partition needs data
> from many parent partitions, which cannot be satisfied without moving data, so
> the DAG scheduler ends the stage and inserts an exchange.

---

## 12. The Spark UI

Every concept in this chapter has a visible counterpart in the Spark UI.
Learning to read the UI is how you turn theory into the ability to debug a real
job, so this section maps the pipeline onto the tabs you will actually open.

### The mental mapping

| Concept from this chapter | Where it appears in the UI |
| --- | --- |
| An [action](../../../90-reference/glossary.md#action) | A **job** in the Jobs tab |
| A DataFrame query and its plan | A query in the **SQL / DataFrame** tab |
| An `Exchange` (shuffle) | A **stage boundary** with shuffle read/write metrics |
| A [partition](../../../90-reference/glossary.md#partition) | A **task** in the Stages tab |
| A physical operator's cost | A node in the SQL plan graph with metrics |
| A cached DataFrame/RDD | An entry in the **Storage** tab |

### The SQL / DataFrame tab

This is the first tab to open for a DataFrame job.
It renders the executed physical plan as a graph, annotating each operator with
metrics: number of output rows, data size, and time.
Use it to confirm the things Catalyst was supposed to do actually happened:

- A `FileScan` node showing pushed filters and a pruned column list confirms
  predicate pushdown and column pruning.
- An `Exchange` node reveals a shuffle; its input/output row counts show how much
  data moved.
- The join node's name (`BroadcastHashJoin` vs. `SortMergeJoin`) confirms the
  strategy.

### Jobs, stages, and tasks

- **Jobs.** One action produces one job (sometimes more). The Jobs tab lists each
  job, its stages, and its duration.
- **Stages.** Each job is split into stages at shuffle boundaries. A job with an
  aggregation or join typically shows at least two stages joined by an exchange.
- **Tasks.** Within a stage, the task table lists one task per partition, with
  duration, input size, shuffle read/write, and spill.
  The **event timeline** and the summary metrics (min / median / 75th / max) are
  the fastest way to spot skew: a max task duration far above the median is the
  signature of a hot partition.

### Executors and Exchange

- **Executors tab.** Shows each executor's cores, memory, active tasks, GC time,
  and shuffle read/write. High GC time points at memory pressure (often the JVM
  object overhead an RDD-heavy job pays and a DataFrame job largely avoids).
- **Exchange in the plan.** Each exchange corresponds to a stage boundary; its
  metrics quantify the shuffle you are trying to minimize.

### Reading stage boundaries

A useful habit: read a physical plan bottom-up and mark every `Exchange`.
Each mark is a stage boundary and a shuffle — the expensive parts of the job.
Then confirm in the Stages tab that the shuffle read/write sizes and task-time
distribution match what you expect.
When they do not, you have found your problem.

> **Production Insight**
> When paging through the UI during an incident, go SQL tab → find the slow query →
> open its longest stage → sort tasks by duration. Skew, spill, and oversized
> partitions all reveal themselves in that four-click path faster than in logs.

### A worked debugging walkthrough

Suppose a daily job that used to finish in 15 minutes now takes two hours.
The pipeline in this chapter gives a systematic diagnosis, and the UI provides the
evidence at each step:

1. **Locate the query.** In the SQL tab, find the query whose duration jumped. Its
   plan graph is the map for everything that follows.
2. **Is it a planning problem or an execution problem?** Scan the plan for an
   unexpected operator — a `SortMergeJoin` where you expected a
   `BroadcastHashJoin`. If the plan itself is wrong, the fix is planning: refresh
   statistics, add a `broadcast()` hint, or correct a UDF that blocked pushdown.
3. **If the plan is right, find the slow stage.** Open the Jobs/Stages tabs and
   sort stages by duration and by shuffle read/write. The biggest data mover is the
   usual suspect.
4. **Inside the slow stage, look at the task distribution.** If the max task time is
   far above the median, you have [skew](../../../90-reference/glossary.md#data-skew);
   if tasks show large "spill (disk)," you have a memory-budget problem.
5. **Match symptom to fix.** Skew → AQE skew join or salting; spill → more memory or
   fewer rows per task; oversized shuffle → let AQE coalesce or set
   `spark.sql.shuffle.partitions` deliberately; wrong join → broadcast or bucket.

Notice that every branch of this walkthrough is a concept from an earlier section.
The UI does not replace understanding the pipeline — it is where the pipeline
becomes observable.

---

## 13. Production perspective

Everything so far exists to serve one goal: running correct, fast, affordable data
pipelines at scale.
This section connects the internals to the decisions senior and staff engineers
make in production.

### The shape of a large-scale pipeline

A typical batch ETL job on Spark reads raw data, cleans and conforms it, joins it
with reference data, aggregates, and writes curated tables.
Mapped onto this chapter's pipeline, each of those steps is DataFrame code that
Catalyst optimizes, and the expensive transitions are the shuffles introduced by
the joins and aggregations.

```python
from pyspark.sql import functions as F

# Read (columnar source; Catalyst will prune columns and push filters)
events = spark.read.parquet("s3://example-bucket/raw/events/dt=2026-07-21/")
users = spark.read.parquet("s3://example-bucket/dim/users/")

curated = (
    events
    .where(F.col("event_type") == "purchase")          # pushed to the scan
    .select("user_id", "amount", "ts")                  # column pruning
    .join(F.broadcast(users.select("user_id", "country")), on="user_id")  # no shuffle of events
    .groupBy("country")                                  # shuffle here
    .agg(F.sum("amount").alias("revenue"))               # partial + final aggregation
)

curated.write.mode("overwrite").parquet("s3://example-bucket/curated/revenue_by_country/dt=2026-07-21/")
```

The design choices that make this job fast are exactly the internals from earlier
sections: filter and select early so the scan reads less; broadcast the small
dimension so the large fact table is never shuffled; rely on partial aggregation so
the one unavoidable shuffle moves partial sums, not raw rows.

### Large joins and large aggregations

- **Large-to-large joins** default to sort-merge join and a full shuffle of both
  sides. Reduce the cost by filtering both sides first, bucketing on the join key
  if the join is frequent, or ensuring statistics exist so AQE/CBO can pick well.
- **Large aggregations** lean on partial aggregation; the risk is skewed keys
  (see below) and an inappropriate shuffle-partition count.

### Network and shuffle as the dominant cost

At scale, CPU is rarely the bottleneck; **data movement** is.
A shuffle writes to disk on the map side, transfers over the network, and reads on
the reduce side.
The engineering objective is therefore to shuffle *less* and *smaller*: prune
columns, filter early, broadcast small sides, and pre-partition (bucket) hot join
keys.

### Skew in production

Skew is the most common cause of a job whose last task runs for hours after the
rest finished in minutes.

- **Detect** it in the Stages tab: max task time and shuffle-read size far above
  the median.
- **Fix** it with AQE skew handling (`spark.sql.adaptive.skewJoin.enabled`,
  default `true` with AQE), salting the hot key, or broadcasting the small side.
- **Do not** respond by adding executors; a single hot partition is one task and
  cannot be parallelized by adding slots.

### Performance tuning checklist

| Lever | Typical action |
| --- | --- |
| Shuffle partitions | Let AQE coalesce, or set `spark.sql.shuffle.partitions` to data volume |
| Join strategy | Broadcast small sides; bucket frequent large joins |
| AQE | Keep `spark.sql.adaptive.enabled = true` (default since 3.2) |
| Skew | Enable AQE skew join; salt hot keys as a fallback |
| Column/predicate | Select needed columns; filter early for pushdown |
| File layout | Right-size files; partition/bucket curated tables |

### The lakehouse and ACID table formats

Modern pipelines increasingly write to **lakehouse** table formats rather than
plain Parquet directories.
[Delta Lake](https://delta.io/), [Apache Iceberg](https://iceberg.apache.org/),
and [Apache Hudi](https://hudi.apache.org/) add a transaction log and metadata over
Parquet files, providing:

- **ACID transactions**, so concurrent writers and readers see consistent data.
- **Schema enforcement and evolution.**
- **Time travel** — querying a table as of an earlier version or timestamp.
- **Efficient upserts and deletes** (`MERGE`), which raw Parquet cannot express.

Crucially, none of this changes the pipeline in this chapter: a write to a Delta or
Iceberg table is still a DataFrame action compiled through Catalyst into an RDD; the
format adds a commit protocol and metadata around the same execution.

```python
# Delta example — the execution path is unchanged; the format adds ACID + MERGE.
curated.write.format("delta").mode("overwrite").save("s3://example-bucket/curated/revenue/")
```

> **Production Insight**
> Small-file proliferation is the classic lakehouse performance trap: frequent
> writes create many tiny Parquet files that slow every later read. Compaction
> (Delta `OPTIMIZE`, Iceberg rewrite actions) is routine maintenance, not an
> optional nicety.

### Managed platforms: Databricks and EMR

Most teams run Spark on a managed platform rather than a self-managed cluster.

- **Databricks** packages Spark with a proprietary, Spark-compatible engine
  (Photon), managed Delta Lake, notebooks, and job orchestration. The APIs and the
  execution model in this chapter are identical; Photon accelerates parts of the
  physical execution transparently.
- **Amazon EMR** runs open-source Spark on AWS, integrated with S3, YARN, and (on
  EMR on EKS) Kubernetes. You manage more of the cluster than on Databricks but use
  the same Spark APIs.

The portability point matters for staff engineers evaluating platforms: because the
programming model and execution pipeline are the same everywhere, the differences
are operational — cost model, autoscaling, proprietary accelerators, and
integration — not fundamental.

### Cost as a first-class concern

On a managed platform you pay for compute time, so *cost* and *latency* are two views
of the same quantity: cluster-seconds.
The internals in this chapter are therefore also a cost model.
A shuffle you removed by broadcasting a dimension table is not just faster — it is
cheaper, because it frees executor-seconds and network that you were billed for.
Three habits keep cost down without heroics:

- **Read less.** Column pruning and predicate pushdown on columnar sources cut the
  most expensive early step: I/O.
- **Shuffle less.** Every avoided or shrunk shuffle removes disk writes, network
  transfer, and disk reads across the whole cluster.
- **Right-size parallelism.** Let AQE coalesce partitions so you are not paying
  scheduler overhead for thousands of near-empty tasks, nor risking out-of-memory on
  a handful of huge ones.

> **Performance note**
> A useful rule of thumb when triaging a costly job: rank stages by shuffle
> read/write size, not by wall-clock time. The biggest data mover is usually the
> biggest lever on both runtime and bill.

### Streaming and incremental pipelines

The same pipeline underlies Structured Streaming: a streaming query is compiled by
Catalyst into physical operators and executed as a series of micro-batches, each of
which is — once again — an `RDD[InternalRow]` run by the schedulers.
The differences are operational rather than architectural: state is kept in a state
store across batches, progress is tracked with checkpoints, and output modes govern
how results are emitted.
Because a streaming job runs continuously, its shuffle and skew characteristics
compound over time, so the tuning instincts from this chapter matter *more*, not
less.

> [!IMPORTANT]
> A vendor-neutral truth to carry into any platform: the code you write becomes a
> Catalyst plan and an `RDD[InternalRow]` regardless of who runs the cluster. Tune
> the plan and the shuffle first; platform-specific features are multipliers on top
> of a sound plan, not substitutes for one.

---

## 14. Common misconceptions

Each misconception below is common, plausible, and wrong. The correction restates a
principle from earlier in the chapter.

### "A DataFrame stores data."

It stores a schema and a
[logical plan](../../../90-reference/glossary.md#logical-plan).
Rows are materialized only when an action triggers execution.
A chain of transformations over a huge table returns instantly precisely because no
data is touched.

### "An RDD stores its data."

An RDD stores partitions, dependencies, and a `compute()` function — its
[lineage](../../../90-reference/glossary.md#lineage) — not the data.
Data exists transiently while a task runs, and persistently only if you `cache()` or
`checkpoint()`.

### "Catalyst executes the query."

[Catalyst](../../../90-reference/glossary.md#catalyst) *plans and optimizes*; it
never touches data.
Execution happens later, when the physical plan's `doExecute()` produces an RDD that
the schedulers run on executors.

### "More executors solve skew."

A single oversized partition is one [task](../../../90-reference/glossary.md#task) on
one core.
Extra [executors](../../../90-reference/glossary.md#executor) add idle capacity, not
speed, for that task.
[Skew](../../../90-reference/glossary.md#data-skew) is fixed by splitting the hot key
(AQE, salting) or removing the shuffle (broadcast), not by scaling out.

### "DataFrames replaced RDDs."

DataFrames are *built on* RDDs.
Every DataFrame compiles down to an
[`RDD[InternalRow]`](../../../90-reference/glossary.md#internalrow); the RDD is the
execution substrate, not a deprecated predecessor.

### "`df.explain()` shows execution."

It shows the *plan*, produced before any data moves.
Runtime behavior — task durations, shuffle sizes, spill — lives in the Spark UI, not
in `explain()`.

---

## 15. Interview questions

These questions are graded by level. For each, the model answer emphasizes *why*,
because that is what separates a memorized fact from real understanding. Treat the
"Common mistake" notes as the traps interviewers watch for.

### Basic

**Q: What are the three Spark APIs, and how do they relate?**
RDD, DataFrame, and Dataset. They are layers over one engine: DataFrames and
Datasets add a schema and a declarative plan and compile down to an
`RDD[InternalRow]`. *Why it matters:* the interviewer is checking that you see them
as layers, not rivals.

- *Common mistake:* calling them alternatives and claiming one "replaced" another.

**Q: What is lazy evaluation, and why does Spark use it?**
Transformations only build a plan; nothing runs until an action.
*Why:* seeing the whole plan before executing is what lets Catalyst reorder filters,
prune columns, and fuse operators. Eager execution would foreclose those global
optimizations.

- *Common mistake:* describing laziness as mere deferral without connecting it to
  optimization.

**Q: What is the difference between a transformation and an action?**
A [transformation](../../../90-reference/glossary.md#transformation) returns a new
DataFrame/RDD (extends the plan); an
[action](../../../90-reference/glossary.md#action) triggers execution and returns a
result or writes output.
*Why:* one action produces one job, which is the unit the scheduler runs.

### Intermediate

**Q: Walk through what happens from `df.filter(...).groupBy(...).count()` to results.**
The transformations build a logical plan; `count()` (the action) hands it to
`QueryExecution`, which analyzes it, optimizes it with Catalyst, plans a physical
plan, and prepares an executed plan whose `doExecute()` yields an
`RDD[InternalRow]`; the DAG scheduler splits it into stages at the `Exchange`, the
task scheduler runs tasks on executors, and the results return to the driver.
*Why:* this is the whole pipeline — narrating it is the point.

- *Common mistake:* jumping straight to "it runs the filter" and skipping planning.

**Q: Why does `groupBy` require a shuffle but `filter` does not?**
`filter` is a [narrow dependency](../../../90-reference/glossary.md#narrow-dependency):
each output partition depends on one input partition, so no data moves.
`groupBy` is a [wide dependency](../../../90-reference/glossary.md#wide-dependency):
a key's rows may live in many partitions and must be brought together, which is a
shuffle.
*Why:* wide vs. narrow is what creates stage boundaries.

**Q: What is the difference between `InternalRow` and `UnsafeRow`?**
`InternalRow` is the interface for a row internally; `UnsafeRow` is its compact,
contiguous binary implementation (Tungsten).
*Why:* `UnsafeRow` cuts GC pressure and makes shuffle serialization a byte copy,
which is a core reason DataFrames are fast.

### Senior

**Q: Why can DataFrame code outperform hand-written RDD code?**
Because Catalyst optimizes the declarative plan (pushdown, pruning, join strategy)
and Tungsten executes it on compact `UnsafeRow`s with whole-stage code generation,
removing interpreter and object overhead.
Hand-written RDD code gets none of that automatically.
*Why:* it demonstrates you connect the optimizer, the row format, and codegen.

- *Common mistake:* attributing the speedup vaguely to "DataFrames are optimized"
  without naming the mechanisms.

**Q: A join is slow and the plan shows `SortMergeJoin` with a large `Exchange`.
What do you consider?**
Whether one side is small enough to broadcast (check size vs.
`autoBroadcastJoinThreshold`, add a `broadcast()` hint or fix stale statistics);
whether the join key is skewed (check task-time distribution, enable AQE skew join,
salt); whether bucketing both sides on the key would remove the shuffle for a
recurring join; and whether filters/column pruning can shrink both sides first.
*Why:* it shows a systematic, plan-driven method rather than guesswork.

**Q: Why does a Python UDF hurt performance, and what are the alternatives?**
A Python UDF is opaque to Catalyst (blocking pushdown and codegen) and forces
per-row serialization across the Python/JVM boundary.
Alternatives: built-in functions (best), or Arrow-based pandas UDFs that move
columnar batches instead of rows.
*Why:* it ties API choice to the execution internals.

### Staff

**Q: Why does Spark still use RDDs internally instead of executing DataFrames
directly?**
The RDD is the execution substrate: it encodes partitions, dependencies (narrow and
wide), and `compute()`, which is exactly the information the DAG and task schedulers
need. Physical operators' `doExecute()` emit RDDs, and a shuffle is naturally a
`ShuffledRDD` (a wide dependency). Rebuilding a second runtime would duplicate this.
*Why:* it shows you understand the layering as a design decision, not legacy debt.

**Q: Design the data layout for a fact table joined daily against a large dimension.
How do you minimize shuffle over time?**
If the dimension is small, broadcast it (no shuffle of the fact). If it is large and
the join is recurring, bucket both tables on the join key so they are co-partitioned
and the shuffle disappears at read time, paying the partitioning cost once at write.
Keep statistics current so AQE/CBO choose correctly, and partition the fact table by
date for pruning.
*Why:* it is a real trade-off between write-time and read-time cost that staff
engineers own.

**Q: When would you deliberately drop to the RDD API in modern Spark?**
For record-level logic that does not map onto DataFrame expressions, integration
with RDD-based libraries, or custom partitioning the structured API cannot express —
accepting that you forfeit Catalyst optimization.
*Why:* it demonstrates judgment about the cost of leaving the optimized path.

> **Interview Insight**
> Across all levels, the strongest answers return to the pipeline and name the
> mechanism. "It shuffles" is weak; "it is a wide dependency, so the DAG scheduler
> ends the stage and inserts an exchange, which writes to disk and fetches over the
> network" is a senior/staff answer.

---

## 16. Revision notes

A condensed recall aid. For interview framing and model answers, see
[Book 2 — Interview Revision Guide](../../../books/02-interview-revision-guide/index.md);
for one-line lookups, see
[Book 4 — Interview Cheat Sheet](../../../books/04-interview-cheat-sheet/index.md).

### The pipeline (memorize this)

```text
User Code → DataFrame → QueryExecution → Logical Plan → Catalyst
  → Physical Plan → SparkPlan.doExecute() → RDD[InternalRow]
  → DAGScheduler → TaskScheduler → Tasks → Executors
```

### API comparison

| Dimension | RDD | DataFrame | Dataset |
| --- | --- | --- | --- |
| Schema | No | Yes | Yes |
| Optimized by Catalyst | No | Yes | Yes (column expressions) |
| Compile-time type safety | No | No | Yes (JVM only) |
| Row format | JVM objects | `UnsafeRow` | `UnsafeRow` |
| Available in PySpark | Yes | Yes | No |

### One-line truths

- A DataFrame is a query, not a table.
- Catalyst plans; executors execute; the RDD appears after physical planning.
- Narrow = no shuffle; wide = shuffle = stage boundary.
- Partial aggregation, broadcast, bucketing, and AQE all exist to reduce shuffle.
- More executors do not fix skew.

### Key configs

| Config | Meaning | Default |
| --- | --- | --- |
| `spark.sql.adaptive.enabled` | Enables AQE | `true` (since 3.2) |
| `spark.sql.autoBroadcastJoinThreshold` | Auto-broadcast size limit | `10MB` |
| `spark.sql.shuffle.partitions` | Reduce-side partition count | `200` |

---

## 17. Exercises

Work these without looking back. No solutions are provided — the goal is to force
recall and reasoning.

### Conceptual

1. Explain, in your own words, why laziness is a *precondition* for optimization
   rather than just a convenience.
2. Given `df.select("a").filter(col("b") > 0)`, explain what Catalyst must do so the
   scan still reads column `b`, and what the optimized plan looks like.
3. Describe the exact point in the pipeline where an `RDD[InternalRow]` first exists,
   and why not earlier.

### Debugging

1. A job's last task runs 20× longer than the median task in its stage. Name the
   likely cause and three distinct fixes, and explain why adding executors is not
   one of them.
2. `explain()` shows a `SortMergeJoin` where you expected a broadcast join. List the
   possible reasons and how you would confirm each.
3. A stage has 200 tasks, most processing a few kilobytes. Identify the config
   involved and how AQE would change the picture.

### Production

1. Design the read/filter/join/aggregate order for a daily revenue-by-country job so
   the large fact table is never shuffled. Justify each choice from the internals.
2. You must join a 2 TB fact table against a 5 GB dimension daily. Compare
   broadcasting, bucketing, and a plain sort-merge join, with the trade-offs of
   each.
3. Explain how writing to a Delta or Iceberg table changes (and does not change) the
   execution pipeline, and what maintenance the format requires.

### Architecture

1. Argue for or against dropping to the RDD API for a specific custom-partitioning
   requirement, stating what you gain and what you forfeit.
2. Sketch how you would detect, at the plan level, that a pipeline is accidentally
   disabling optimization through UDF use.

---

## 18. Thought experiments

Open-ended prompts for staff-level reasoning about distributed systems and Spark's
design. There are no single right answers; the value is in the argument.

1. **If memory were infinite and free, would shuffle still be expensive?**
   Reason about network and the all-to-all fetch independent of memory, and about
   what "expensive" means when the bottleneck moves.
2. **Why did Spark choose lineage-based recovery over replication?**
   Consider the storage cost of replication versus the recomputation cost of
   lineage, and when each wins. When would you deliberately `checkpoint` to convert
   one into the other?
3. **Suppose you had to add a fourth API above Dataset. What limitation would it
   remove, and what would it necessarily give up?**
   Use the RDD→DataFrame→Dataset pattern (each step trades generality for
   optimization or safety) to structure the argument.
4. **Where should the boundary between "engine decides" and "engineer decides" sit?**
   Catalyst reorders filters but not your table layout. Argue what should be
   automatic and what should stay in the engineer's hands, and why.
5. **If you were designing skew handling from scratch, how would you detect a hot
   key before the shuffle rather than after?**
   Consider sampling, statistics, and the cost of being wrong in each direction.

---

## Source code references

The following files are the primary sources for this chapter, pinned to Spark
3.5.1. Reading them alongside this text is the fastest way to make the concepts
concrete.

| File | Responsibility |
| --- | --- |
| [`RDD.scala`](https://github.com/apache/spark/blob/v3.5.1/core/src/main/scala/org/apache/spark/rdd/RDD.scala) | The RDD abstraction: partitions, dependencies, `compute()`, caching, checkpointing. |
| [`QueryExecution.scala`](https://github.com/apache/spark/blob/v3.5.1/sql/core/src/main/scala/org/apache/spark/sql/execution/QueryExecution.scala) | Drives a logical plan through analysis, optimization, physical planning, and preparation; `toRdd`. |
| [`Analyzer.scala`](https://github.com/apache/spark/blob/v3.5.1/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/analysis/Analyzer.scala) | Resolves and type-checks the logical plan against the catalog. |
| [`Optimizer.scala`](https://github.com/apache/spark/blob/v3.5.1/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/optimizer/Optimizer.scala) | Catalyst's logical rewrite rules (pushdown, pruning, folding). |
| [`SparkPlan.scala`](https://github.com/apache/spark/blob/v3.5.1/sql/core/src/main/scala/org/apache/spark/sql/execution/SparkPlan.scala) | Base of all physical operators; `doExecute()` and distribution contracts. |
| [`WholeStageCodegenExec.scala`](https://github.com/apache/spark/blob/v3.5.1/sql/core/src/main/scala/org/apache/spark/sql/execution/WholeStageCodegenExec.scala) | Fuses operators into a single generated function. |
| [`UnsafeRow.java`](https://github.com/apache/spark/blob/v3.5.1/sql/catalyst/src/main/java/org/apache/spark/sql/catalyst/expressions/UnsafeRow.java) | The compact binary row format (Tungsten). |
| [`ShuffleExchangeExec.scala`](https://github.com/apache/spark/blob/v3.5.1/sql/core/src/main/scala/org/apache/spark/sql/execution/exchange/ShuffleExchangeExec.scala) | The physical shuffle (an `Exchange`), producing a `ShuffledRDD`. |
| [`DAGScheduler.scala`](https://github.com/apache/spark/blob/v3.5.1/core/src/main/scala/org/apache/spark/scheduler/DAGScheduler.scala) | Splits the RDD graph into stages at wide dependencies and submits them. |

---

## Key takeaways

- The three APIs are **layers over one engine**. RDD gives distribution and
  fault tolerance; DataFrame adds schema, Catalyst, and Tungsten; Dataset adds
  compile-time type safety on the JVM. All compile to an `RDD[InternalRow]`.
- **Laziness enables optimization.** Because transformations only build a plan,
  Catalyst can rewrite the whole query before any data moves.
- **The pipeline never changes:** user code → DataFrame → QueryExecution → logical
  plan → Catalyst → physical plan → `doExecute()` → `RDD[InternalRow]` →
  DAGScheduler → TaskScheduler → tasks → executors. The RDD is the seam between
  Spark's compiler (Module 2) and its runtime (Module 1).
- **Catalyst plans; executors execute.** The RDD does not exist until after
  physical planning, which is why `explain()` shows plans, not runtime metrics.
- **`UnsafeRow` plus whole-stage codegen** is why DataFrames beat hand-written RDD
  code: compact rows, little GC, and no per-row interpreter overhead.
- **Shuffle and skew dominate real performance.** Reduce shuffle with partial
  aggregation, broadcast joins, bucketing, and AQE; fix skew by splitting hot keys
  or removing the shuffle — never by adding executors.
- **The model is portable.** Delta, Iceberg, Databricks, and EMR change the storage
  guarantees and the operations around Spark, not the execution pipeline itself.

## See also

- Previous: [Module 1 — Spark Architecture and Execution Fundamentals](../module-01-spark-architecture/index.md)
- Related lessons:
  [Lazy evaluation](../module-01-spark-architecture/05-lazy-evaluation.md) ·
  [DataFrames](../module-01-spark-architecture/06-dataframes.md) ·
  [Jobs, stages, and tasks](../module-01-spark-architecture/07-jobs-stages-and-tasks.md) ·
  [DAG scheduler](../module-01-spark-architecture/08-dag-scheduler.md)
- [Module 2 overview](index.md) · [Glossary](../../../90-reference/glossary.md)
- Conceptual homes in [Book 1](../index.md): Chapter 7 (Catalyst and Tungsten),
  Chapter 8 (RDDs), Chapter 9 (DataFrames and Datasets), Chapter 20 (Partitioning
  and Shuffle), Chapter 24 (Data Skew).

## Terms introduced

- [RDD](../../../90-reference/glossary.md#rdd),
  [DataFrame](../../../90-reference/glossary.md#dataframe),
  [Dataset](../../../90-reference/glossary.md#dataset),
  [encoder](../../../90-reference/glossary.md#encoder)
- [Query execution](../../../90-reference/glossary.md#query-execution),
  [logical plan](../../../90-reference/glossary.md#logical-plan),
  [physical plan](../../../90-reference/glossary.md#physical-plan)
- [InternalRow](../../../90-reference/glossary.md#internalrow),
  [UnsafeRow](../../../90-reference/glossary.md#unsaferow),
  [Tungsten](../../../90-reference/glossary.md#tungsten),
  [whole-stage code generation](../../../90-reference/glossary.md#whole-stage-code-generation)
- [narrow dependency](../../../90-reference/glossary.md#narrow-dependency),
  [wide dependency](../../../90-reference/glossary.md#wide-dependency),
  [shuffle](../../../90-reference/glossary.md#shuffle),
  [data skew](../../../90-reference/glossary.md#data-skew)
- [broadcast join](../../../90-reference/glossary.md#broadcast-join),
  [bucketing](../../../90-reference/glossary.md#bucketing),
  [Adaptive Query Execution (AQE)](../../../90-reference/glossary.md#adaptive-query-execution-aqe),
  [lineage](../../../90-reference/glossary.md#lineage)
