---
title: "Lesson 5 — Partitions, memory, dynamic allocation, and production debugging"
description: A production capstone connecting Spark partitions, shuffle, executors, memory, AQE, dynamic allocation, YARN capacity, and evidence-led debugging on EMR.
status: draft
audience: advanced
tags: [module-2, partitions, shuffle, memory, aqe, dynamic-allocation, yarn, emr, debugging]
owner: "@spark-handbook/maintainers"
created: 2026-09-07
updated: 2026-09-07
---

# Lesson 5 — Partitions, memory, dynamic allocation, and production debugging

A Spark job is not fixed by increasing whichever configuration mentions the
symptom. More shuffle partitions do not create CPUs. More executor heap does not
fix a YARN container killed by non-heap memory. More executors do not split one
skewed partition. This chapter builds the production mental model needed to choose
the correct lever from evidence.

## Overview

Earlier lessons established the execution engine:

- [Lesson 2](02-rdd-execution-engine-internals.md) explained partitions, lineage,
  dependencies, and how one task computes one partition.
- [Lesson 3](03-spark-sql-execution-and-catalyst.md) connected the DataFrame API
  to plans, `Exchange`, stages, tasks, and executor execution.
- [Lesson 4](04-spark-joins-and-shuffle-deep-dive.md) followed join data through
  shuffle, AQE, skew handling, and local disk.

Lesson 5 is the **production capstone**. It connects those mechanisms to resource
management on AWS EMR and YARN: which partitions exist, how many tasks can run,
where memory goes, why executors do or do not scale, and how to debug without
guessing.

The running environment is a realistic shared cluster:

```text
19 EMR nodes × ~500 GB local disk
~15 concurrent Spark applications
dynamic allocation enabled
5–10 typical executors/application
4 cores/executor
12 GB executor heap + 2 GB memory overhead
spark.sql.shuffle.partitions = 200
AQE, partition coalescing, and skew-join handling enabled
Iceberg tables, large shuffles, persisted data, and some localCheckpoint usage
```

The exact numbers are examples. The reasoning applies to any Spark 3.5.x
deployment using a resource manager.

## Learning objectives

After this lesson you can:

- Separate input partitions, shuffle partitions, Parquet row groups, tasks,
  executors, YARN containers, and physical cluster capacity.
- Explain why shuffle and spill are different disk consumers.
- Reason about executor concurrency without pretending memory is divided equally
  among tasks.
- Explain the limits of [AQE](../../../90-reference/glossary.md#adaptive-query-execution-aqe),
  especially for aggregation skew.
- Diagnose JVM heap pressure separately from YARN container-overhead pressure.
- Trace [dynamic allocation](../../../90-reference/glossary.md#dynamic-allocation)
  from scheduler backlog to a YARN allocation decision.
- Use the Spark UI, physical plan, and YARN evidence to identify the constrained
  layer before changing configuration.

---

## 1. The execution model: planning is not execution

Use this chain consistently:

```text
User code
  ↓
DataFrame / Spark SQL
  ↓
QueryExecution
  ↓
Logical Plan
  ↓
Catalyst analysis and optimization
  ↓
Physical Plan
  ↓
Spark execution / internal RDD layer
  ↓
DAGScheduler
  ↓
TaskScheduler
  ↓
Tasks
  ↓
Executors
```

[Catalyst](../../../90-reference/glossary.md#catalyst) determines a valid and
efficient way to execute the query. The [Physical Plan](../../../90-reference/glossary.md#physical-plan)
contains concrete scans, filters, aggregations, joins, sorts, and `Exchange`
operators. Catalyst does **not** read rows, run tasks, or move shuffle blocks.

When an action starts execution, physical operators produce the internal
partitioned work. The [DAG scheduler](../../../90-reference/glossary.md#dag-scheduler)
cuts it into stages at shuffle boundaries. The
[Task scheduler](../../../90-reference/glossary.md#task-scheduler) sends one task
per partition to executor task slots. Executors perform the actual reads,
computation, shuffle I/O, and output writes.

This separation is the first debugging boundary:

| Evidence | Layer implicated |
| --- | --- |
| Wrong join or unexpected `Exchange` in `explain()` | Planning, statistics, or query shape |
| One stage with one extreme task | Runtime data distribution |
| Many pending tasks but no new executors requested | Spark application / dynamic allocation |
| Executors requested but not allocated | YARN queue, node fit, or cluster capacity |
| YARN physical-memory kill with healthy JVM heap | Container overhead / native / Python memory |

> **Production Insight**
> Always identify whether the failure is in planning, task execution, Spark
> capacity requests, or YARN allocation. A configuration from the wrong layer
> cannot solve the problem.

<!-- -->

> **Interview takeaway**
> "Catalyst plans; schedulers divide and place work; executors process data.
> I debug those as separate layers rather than saying Catalyst executes a query."

---

## 2. Partitions, tasks, executors, containers, and the cluster

A [partition](../../../90-reference/glossary.md#partition) is a unit of
distributed data and work. A [task](../../../90-reference/glossary.md#task) is one
execution attempt to process one partition in one stage. If that attempt fails,
Spark can run another attempt for the same partition.

An [executor](../../../90-reference/glossary.md#executor) is a long-lived Spark
process on a worker node. It runs tasks, manages execution and storage memory, and
reads or writes shuffle and cache blocks. In Spark on YARN, an executor runs
inside a YARN container allocation. Neither an executor nor a container is "the
cluster": the cluster is the collection of machines and their resource capacity.

```text
Physical EMR cluster
  ↓ provides CPU, memory, disk, network
YARN allocates a container/resource envelope
  ↓ launches
Spark executor process
  ↓ offers task slots
Tasks
  ↓ each processes
One partition
```

### What `executor.cores` means

With `executor.cores=4`, an executor generally offers four concurrent task slots:

```text
Executor JVM (4 cores)
├── Task A → partition 17
├── Task B → partition 18
├── Task C → partition 19
└── Task D → partition 20
```

It does **not** mean each task receives exactly one quarter of executor memory.
Tasks share Spark's managed execution-memory region. Their needs vary: a filter
may hold almost no state, while a hash aggregation may hold a large map. Four
concurrent tasks can therefore compete asymmetrically and spill at different
times.

> **Production Insight**
> Executor sizing couples concurrency and memory pressure. Raising cores per
> executor increases concurrent tasks sharing the same heap; it can increase spill
> even when total cluster memory is unchanged.

<!-- -->

> **Interview takeaway**
> "One task normally processes one partition. `executor.cores` controls concurrent
> task slots, not a fixed per-task memory allocation; execution memory is shared."

---

## 3. Input partitions are not shuffle partitions

This distinction prevents one of the most common tuning errors.

### Input or file-scan partitions

File sources create scan partitions from:

- File sizes and the number/layout of files.
- `spark.sql.files.maxPartitionBytes`.
- `spark.sql.files.openCostInBytes`, which models the cost of opening many small
  files and affects how Spark groups them.
- Whether the format and compression codec permit splitting.
- Data-source-specific planning, including Iceberg scan tasks and metadata.

Conceptually, a splittable 1 GB Parquet file with
`spark.sql.files.maxPartitionBytes≈128 MB` may produce about eight input
partitions. This is an approximation: footer boundaries, row groups, open cost,
and source planning affect the result.

### Shuffle partitions

When a physical operator requires redistribution—`groupBy`, many joins,
`repartition`, `distinct`—Spark creates shuffle output partitions.
`spark.sql.shuffle.partitions=200` sets the **initial default** count for SQL
shuffles, subject to AQE adapting downstream reads.

```text
1 GB Parquet
  ↓ file scan planning
~8 input partitions
  ↓ filter/select (narrow)
~8 tasks
  ↓ groupBy requires Exchange
200 initial shuffle partitions
  ↓ AQE may coalesce their downstream reads
fewer effective reduce tasks
```

Therefore:

```text
input partitions ≠ shuffle partitions
```

Changing `spark.sql.shuffle.partitions` does not split every input file, create
executor slots, or add CPUs. It changes the initial number of buckets produced by
eligible SQL shuffles.

> **Production Insight**
> Diagnose the phase. If a scan stage has too little parallelism, inspect files
> and scan partitioning. If a post-`Exchange` stage has oversized tasks, inspect
> shuffle partitioning and AQE. The same configuration does not govern both.

<!-- -->

> **Interview takeaway**
> "`spark.sql.shuffle.partitions` controls initial SQL shuffle buckets, not file
> scan partitions or cluster CPU. A 1 GB file might create eight scan partitions
> and then a `groupBy` create 200 shuffle partitions."

---

## 4. Parquet row groups are storage structures, not Spark tasks

A Parquet file contains row groups. A row group is a horizontal range of rows;
inside it, each column is stored as a separate column chunk.

```text
Parquet File
├── Row Group 1
│   ├── customer_id column chunk
│   ├── amount column chunk
│   └── date column chunk
├── Row Group 2
│   ├── customer_id column chunk
│   ├── amount column chunk
│   └── date column chunk
└── Row Group 3
    ├── customer_id column chunk
    ├── amount column chunk
    └── date column chunk
```

Columnar storage means values from the same column are stored together:

```text
Row-oriented:
1,A,100
2,B,200
3,C,300

Columnar:
ID:     1,2,3
Name:   A,B,C
Salary: 100,200,300
```

Spark can read only requested columns, compressed according to their own value
patterns. Row-group statistics can also let a reader skip a group whose min/max
cannot satisfy a predicate.

But keep the layers separate:

```text
Parquet row group = on-disk storage layout
Spark partition   = runtime unit of data/work
Task              = attempt to process one Spark partition
```

A scan partition may align with one or more row groups, or cover a split
described by the source. Alignment is an implementation/planning choice, not an
identity.

> **Production Insight**
> A large-file problem and a poor-row-group problem can look similar in scan
> metrics but require different fixes. Inspect file count/size, row-group
> statistics, and pushed filters before rewriting data.

<!-- -->

> **Interview takeaway**
> "Row groups belong to Parquet storage; Spark partitions belong to execution.
> Row groups enable column pruning, compression, and statistics-based skipping,
> but they are not automatically one task each."

---

## 5. Narrow and wide dependencies

A [narrow dependency](../../../90-reference/glossary.md#narrow-dependency) lets a
child partition obtain its data from at most one parent partition. Filters,
projections, and built-in column expressions are typically narrow and can be
pipelined in one stage.

A [wide dependency](../../../90-reference/glossary.md#wide-dependency) requires a
child partition to obtain data from many parent partitions. The required
redistribution creates a shuffle and therefore a stage boundary.

```text
Transformation in the physical execution graph
  ↓
Required distribution already satisfied?
├── yes → narrow/pipelined work can continue in the stage
└── no  → Exchange → shuffle → new stage
```

At the DataFrame level:

| Operation | Typical behavior | Important qualification |
| --- | --- | --- |
| `filter`, `select`, `withColumn` | Narrow | Python UDFs can break code generation, but do not inherently shuffle |
| `groupBy` | Wide | Final aggregation requires keys co-located |
| `repartition` | Wide | Explicit redistribution |
| `distinct` | Wide | Equal rows must meet |
| `join` | Often wide | Broadcast may avoid shuffling the large side; existing partitioning can matter |

The dependency belongs to the physical execution, not merely the API method name.
Do not claim every transformation always has one fixed dependency type under
every strategy.

> **Production Insight**
> Read the Physical Plan. An `Exchange` is stronger evidence of a shuffle than an
> assumption based on the source code's method names.

<!-- -->

> **Interview takeaway**
> "Narrow work can pipeline because each child partition reads at most one parent;
> wide work needs data from many parents, so Spark inserts a shuffle and stage
> boundary. I confirm that in the Physical Plan."

---

## 6. Shuffle: redistribution, not merely disk I/O

A [shuffle](../../../90-reference/glossary.md#shuffle) redistributes records
between partitions according to the partitioning required downstream.

For `groupBy("customer_id")`, all rows for one customer must reach the same final
aggregation partition:

```text
Upstream partitions
  ↓ hash(customer_id) selects a destination bucket
Shuffle map tasks write blocks for destination partitions
  ↓ local shuffle files + block locations
Downstream tasks fetch their relevant blocks, often remotely
  ↓
Destination partitions grouped by customer_id
```

The redistribution is logical; the implementation writes map output locally and
downstream tasks fetch the necessary blocks. "Local files" does not mean all
consumers are local. A reduce task normally fetches its bucket from many nodes.

AQE coalescing does not necessarily rewrite 200 physical shuffle buckets into 20
new files. It can create fewer downstream tasks whose partition specifications
read groups of existing shuffle blocks:

```text
200 map-output shuffle partitions already written
  ↓ AQE groups adjacent/small partition specifications
20 downstream tasks, each reading several existing partitions
```

Keep four concepts separate:

- **Shuffle:** redistribution.
- **Spill:** temporary disk use because execution state exceeded memory.
- **Cache/persist:** reusable computed blocks.
- **Checkpoint:** lineage truncation backed by local or durable storage.

> **Production Insight**
> A `blockmgr-*` directory can contain all of these categories. Attribute bytes
> using the plan, UI metrics, Storage tab, and file prefixes before tuning disk.

<!-- -->

> **Interview takeaway**
> "Shuffle is data redistribution. Map tasks write partitioned blocks and reduce
> tasks fetch their bucket, often remotely. AQE coalescing can assign several
> existing buckets to one task without reshuffling them into a new file."

---

## 7. Join strategies and two different uses of hashing

[Lesson 4](04-spark-joins-and-shuffle-deep-dive.md) gives the full join treatment.
For production diagnosis, retain this comparison:

| Strategy | Data movement | Per-task data structure | Best fit |
| --- | --- | --- | --- |
| Sort Merge Join | Hash-partition both sides, shuffle, sort each side | Merge cursors over sorted streams | Two large, sortable relations |
| Shuffled Hash Join | Hash-partition/shuffle both sides | Hash table for each build-side partition | Build partitions are small enough; avoids sort |
| Broadcast Hash Join | Broadcast the small side; large side need not shuffle for the join | One local hash table per executor/task context | One side is genuinely small |

**Hash partitioning** answers: "Which destination partition receives this row?"
It is a routing decision.

**A hash table** answers: "Where is the matching build-side row?"
It is an in-memory lookup structure.

The same hash concept appears in both, but they solve different problems.

### Why relation lookup can still shuffle hundreds of gigabytes

Spark is a distributed batch engine, not a generic indexed point-lookup engine.
If a lookup relation is too large to broadcast and neither side is already
compatibly partitioned, Spark must redistribute data to match keys. Prefer:

- Filtering and projecting the lookup side before the join.
- Broadcasting only when the materialized side genuinely fits.
- Appropriate table layout when repeated access patterns justify it.
- A serving/indexed engine when the workload is truly low-latency point lookup.

> **Production Insight**
> "Lookup table" is a business label, not a physical property. Measure its
> post-filter size and inspect the chosen join before assuming broadcast.

<!-- -->

> **Interview takeaway**
> "Sort Merge Join shuffles and sorts both large sides; Shuffled Hash Join shuffles
> both and builds a partition-local hash table; Broadcast Hash Join copies a small
> side and avoids the large-side shuffle. Hash partitioning routes rows; a hash
> table finds matches."

---

## 8. AQE: adapt downstream work from runtime evidence

[Adaptive Query Execution](../../../90-reference/glossary.md#adaptive-query-execution-aqe)
wraps the Physical Plan and uses runtime map-output statistics after query stages
finish:

```text
Initial Physical Plan
  ↓ query stage executes
Runtime row/byte/partition statistics become available
  ↓
AQE replans eligible downstream operators
  ├── coalesce small shuffle partitions
  ├── split eligible skewed join partitions
  └── change eligible join strategy
```

With `spark.sql.adaptive.coalescePartitions.enabled=true`, Spark may turn 200
tiny logical shuffle partitions into fewer downstream task assignments. That
reduces scheduler overhead and tiny tasks; it does not imply a new 200→20
reshuffle.

AQE can also use actual sizes to convert an eligible join strategy and can split
skewed partitions for eligible joins when
`spark.sql.adaptive.skewJoin.enabled=true`.

Its limit matters more than its feature list: **AQE cannot undo bytes that an
upstream stage has already read and written.** It improves later choices. Early
filtering, column pruning, and sensible data layout remain necessary.

> **Production Insight**
> Compare the initial and final adaptive plans in the SQL UI. If the expensive
> shuffle already completed, evaluate AQE by the work it saved downstream—not by
> expecting it to erase the completed write.

<!-- -->

> **Interview takeaway**
> "AQE replans eligible downstream work using runtime stage statistics. It can
> coalesce reads, handle eligible join skew, and switch join strategies, but it
> cannot magically undo a shuffle already written."

---

## 9. Join skew and aggregation skew require different remedies

[Data skew](../../../90-reference/glossary.md#data-skew) means partitions carry
very unequal work. If `customer_id=999` dominates, deterministic hash
partitioning sends all of those rows to the same bucket:

```text
customer_id = 999 repeated at huge volume
  ↓ same hash destination
one oversized partition
  ↓
one task becomes the stage straggler
```

### Join skew

AQE's skew-join optimization can split an eligible oversized shuffled join
partition and pair its pieces with replicated matching data from the other side.
This is join-specific physical-plan logic.

### Aggregation skew

For `groupBy("customer_id")`, the hot key's final state still belongs to one
logical group. `skewJoin.enabled` is **not** a generic group-by-skew solution.
Severe aggregation skew can require two-stage aggregation with targeted salting:

```text
999
  ↓ add controlled salt
999_0  999_1 ... 999_9
  ↓ parallel partial aggregates
remove salt
  ↓ second aggregation
999 final result
```

Use salting only after:

1. Confirming the hot key in task metrics and data profiling.
2. Checking whether it represents legitimate data or a source-quality defect.
3. Reducing/filtering data before the shuffle where possible.
4. Verifying the skew materially affects SLA, cost, or stability.

Do not salt every key: it expands key space, complicates logic, and introduces a
second aggregation.

Task patterns provide clues:

| Pattern | First hypothesis |
| --- | --- |
| One task among 200 is extreme | One hot key / extreme partition skew |
| A group of tasks is consistently larger | Multiple hot keys or broader imbalance |
| All tasks are similarly slow | Overall I/O, CPU, memory, or insufficient capacity—not classic skew |

> **Production Insight**
> Adding executors does not divide one partition. Fix the data distribution or
> split the hot key's work.

<!-- -->

> **Interview takeaway**
> "AQE skew-join handling applies to eligible joins, not generic aggregation
> skew. For a verified hot group-by key, I first reduce data and validate the
> source; only then use targeted two-stage aggregation or salting."

---

## 10. Aggregation state and spill

A SQL aggregation typically uses:

```text
HashAggregate (partial, map side)
  ↓
Exchange / shuffle
  ↓
HashAggregate (final, reduce side)
```

Partial aggregation can dramatically reduce shuffle. A 500 GB input may produce
30 GB of shuffle if each input partition repeatedly sees the same keys and
combines them before writing. Input bytes and shuffle bytes are not expected to
match.

Aggregation memory depends on:

- Number of groups held concurrently.
- Size of the state per group.
- Number of concurrent tasks sharing executor memory.

`SUM`, `COUNT`, `MIN`, and `MAX` hold compact fixed-size state. `collect_list`,
`collect_set`, and exact distinct-style operations can maintain growing state and
consume far more memory.

[Spill](../../../90-reference/glossary.md#spill) is temporary disk I/O used when
intermediate execution data cannot remain comfortably in memory:

```text
aggregation → large hash map → spill runs
sort        → large sort buffers → spill runs
hash join   → large build-side structure / related buffers → possible spill
```

A 100 GB input does not require 100 GB of RAM: tasks process partitions
incrementally. Memory is required for the active partition's buffered operator
state, not the whole DataFrame.

With 16 GB heap and 4 cores, do **not** claim "4 GB per task." The four concurrent
tasks share managed memory and have unequal needs.

> **Production Insight**
> When spill is excessive, inspect group cardinality, state type, partition size,
> skew, and concurrent tasks before simply adding heap.

<!-- -->

> **Interview takeaway**
> "Aggregation memory follows groups × state size, not input bytes. Partial
> aggregation can reduce shuffle greatly, while growing states such as
> `collect_list` can spill even on moderate input."

---

## 11. Shuffle versus spill

| Concept | Meaning | Spark UI metrics | Diagnostic question |
| --- | --- | --- | --- |
| Shuffle | Redistribution of data between partitions | Shuffle Read / Shuffle Write | Why must this data move? |
| Spill | Temporary disk write due to execution-memory pressure | Memory Bytes Spilled / Disk Bytes Spilled | Why could buffered state not stay in memory? |

Example:

```text
Input                 = 500 GB
Shuffle Write         =  80 GB
Disk Bytes Spilled    = 300 GB
```

The shuffle volume is 80 GB. The 300 GB spill is repeated or merged intermediate
data written while sorting, aggregating, or building execution structures. Spill
metrics can exceed both input and shuffle because the same logical bytes may be
written during multiple merge passes.

Treat them as two investigations:

1. Why does the plan require 80 GB of redistribution?
2. Why did processing those partitions require 300 GB of temporary spill?

> **Production Insight**
> Disk capacity must accommodate both, but the remedies differ. Reduce rows/width
> to reduce shuffle; improve partition/state sizing to reduce spill.

<!-- -->

> **Interview takeaway**
> "Shuffle answers why data moved; spill answers why execution state went to disk.
> A job can write 80 GB of shuffle and spill 300 GB—300 GB does not become the
> shuffle size."

---

## 12. Executor memory and the YARN container boundary

For Spark on YARN:

```text
executor.memory (JVM heap)
  +
executor.memoryOverhead (non-heap/container allowance)
  ≈
YARN executor-container memory request/boundary
```

`executor.memoryOverhead` is not "Python memory." It covers memory outside the
configured JVM heap, including:

- JVM non-heap areas and thread stacks.
- Native libraries and direct/off-heap buffers.
- Python worker processes in PySpark.
- Other child-process or native allocations.

Pandas UDFs, `mapInPandas`, `applyInPandas`, `toPandas`, Arrow batches, and large
Python objects can materially increase this non-heap/process footprint.

Distinguish failure signatures:

| Symptom | Investigate first |
| --- | --- |
| `java.lang.OutOfMemoryError: Java heap space` | Heap consumers, execution/storage memory, partition/state size, `executor.memory` |
| YARN: container killed for exceeding physical memory | Total process/container use, overhead, Python/native/direct memory |

If heap peaks at 9 GB of a 12 GB heap but YARN kills a container configured as
12 GB + 2 GB overhead, blindly increasing heap can make the overhead problem
worse by increasing the heap request without allocating enough non-heap headroom.

> **Production Insight**
> Correlate the exact kill message with executor metrics and process type. Heap
> OOM and container-limit kill are different capacity failures.

<!-- -->

> **Interview takeaway**
> "`executor.memory` is JVM heap; memory overhead covers the rest of the YARN
> container, including Python, native, direct, and JVM non-heap memory. A YARN
> physical-memory kill with spare heap points to overhead, not automatically heap."

---

## 13. Execution memory and storage memory

Spark's [unified memory model](../../../90-reference/glossary.md#unified-memory-model)
shares a managed region between:

- **Execution memory:** joins, aggregation maps, sorts, and shuffle-related
  execution structures.
- **Storage memory:** cached/persisted blocks.

Execution can borrow available space and evict storage blocks according to
Spark's rules. Storage does not simply evict active execution state. This
asymmetry protects in-progress computation; evicted cached blocks can normally be
recomputed from lineage.

`spark.memory.fraction` controls how much heap (after reserved memory) enters this
unified region. `spark.memory.storageFraction` defines the storage region protected
from execution eviction. Defaults are usually appropriate. Changing them without
evidence can trade one problem—spill—for another—cache churn or general heap
pressure.

> **Production Insight**
> If cached blocks repeatedly disappear while a wide stage runs, that may be
> execution borrowing unified memory—not a cache bug. First ask whether caching
> that dataset is valuable.

<!-- -->

> **Interview takeaway**
> "Execution and storage share Spark's unified memory region. Execution can evict
> recomputable storage blocks when needed; storage cannot evict active execution
> state. I leave memory fractions at defaults unless metrics prove a reason."

---

## 14. Cache, local checkpoint, and durable checkpoint

| Mechanism | Where data lives | Lineage retained? | Executor loss |
| --- | --- | --- | --- |
| Cache/persist | Executor BlockManagers (memory/disk by storage level) | Yes | Lost blocks can normally recompute |
| `localCheckpoint()` | Executor-local storage, often `rdd_*` blocks | **Truncated** | Lost block may be unrecoverable: `Checkpoint block not found` |
| Durable checkpoint | Reliable configured storage such as HDFS/S3 | Truncated after materialization | Executor removal does not destroy durable data |

The driver stores block-location metadata; it does not pull an entire cached
DataFrame. Caching is lazy and materializes during an action.

Dynamic allocation can remove executors that contain cached blocks. Cache does
not guarantee executor retention; removed blocks may be recomputed. Modern Spark
can account for cached executors using cached-executor idle timeout settings, but
that is policy—not durability.

Checkpointing also does not inherently pin an executor. Durability depends on
where checkpoint data lives. Local checkpoint is specifically risky under
executor churn because it combines local storage with truncated lineage.

> **Production Insight**
> Treat `localCheckpoint` as an availability trade-off, not a cheaper durable
> checkpoint. On dynamically allocated production clusters, document why the
> risk is acceptable.

<!-- -->

> **Interview takeaway**
> "Cache keeps lineage, so lost executor blocks can be recomputed. Local checkpoint
> truncates lineage but stores data locally, so executor loss can be fatal.
> Durable checkpoint survives executor removal. Cache does not categorically
> prevent dynamic allocation from removing an executor."

---

## 15. Dynamic allocation

[Dynamic allocation](../../../90-reference/glossary.md#dynamic-allocation) adjusts
the number of executors according to scheduler demand and idleness.

| Configuration | Meaning |
| --- | --- |
| `spark.dynamicAllocation.enabled` | Enables executor scaling |
| `minExecutors` | Lower bound Spark keeps |
| `initialExecutors` | Starting target, reconciled with configured initial instances and minimum |
| `maxExecutors` | Upper bound Spark may request—not a reservation |
| `executorIdleTimeout` | Idle duration before a removable executor is eligible |
| `schedulerBacklogTimeout` | Initial pending-task duration before requesting more executors |
| `sustainedSchedulerBacklogTimeout` | Continued-backlog interval for subsequent scale-up rounds |

Lifecycle:

```text
Pending-task backlog grows
  ↓ persists beyond backlog timeout
Spark requests more executors
  ↓
YARN evaluates queue, CPU, memory, node fit, and policy
  ↓ if approved
containers launch → executor JVMs register → tasks run
  ↓
executors become idle
  ↓ idle timeout and removal eligibility
Spark requests removal
  ↓
YARN releases containers/resources
```

Scale-up is not instantaneous and dynamic allocation is not infinite scaling.
It cannot exceed `maxExecutors`, cannot force YARN to provide capacity, and
cannot parallelize a stage beyond its task count.

> **Production Insight**
> `maxExecutors=50` means "Spark may ask for at most 50." It does not mean YARN
> reserves or guarantees 50 executors.

<!-- -->

> **Interview takeaway**
> "Dynamic allocation changes Spark's requested executor target from backlog and
> idleness. YARN still decides whether the request fits. `maxExecutors` is a
> ceiling, not guaranteed capacity."

---

## 16. Spark, YARN, and physical cluster resources

There are three control layers:

```text
Layer 1 — Spark SQL / Catalyst / AQE
           decides work shape: operators, partitions, shuffles

Layer 2 — Spark application / dynamic allocation
           decides desired executor capacity

Layer 3 — YARN
           decides whether requested containers can be allocated

Physical EMR cluster
           provides actual CPU, memory, nodes, disk, and network
```

Mental model:

```text
Spark requests.
YARN decides.
The cluster provides.
```

Example: a cluster exposes 100 vcores. With 4-core executors, 20 executors consume
80 vcores. Asking for ten more means asking for 40 additional vcores. YARN can
refuse because of CPU, memory, queue limits, other applications, per-user or
per-application limits, node labels, or inability to fit the executor's combined
resource shape on any node.

If YARN reports no CPU resources, increasing `spark.sql.shuffle.partitions`
creates more pending tasks. It does not manufacture CPU.

> **Production Insight**
> Cluster capacity and application capacity differ: free cluster metrics do not
> guarantee your queue, user, or executor shape can consume that capacity.

<!-- -->

> **Interview takeaway**
> "Spark determines work and requests executors; YARN enforces allocation policy;
> physical nodes provide resources. More tasks can expose parallelism but cannot
> create capacity."

---

## 17. Production issue: executors appear not to release

Scenario: the application reaches `maxExecutors`, work falls, but the executor
count appears stuck.

Investigate in order:

1. Is dynamic allocation actually enabled in the effective Spark configuration?
2. Is the scheduler idle, or are there streaming batches, retries, barrier stages,
   pending tasks, or background work?
3. Has `executorIdleTimeout` elapsed continuously?
4. Does the Spark driver log/UI show executor-removal requests?
5. Are executors still marked active or running tasks?
6. Are cached-block timeout settings changing eligibility?
7. Did YARN receive and complete the container-release request?
8. Does the Spark UI executor timeline agree with YARN's container lifecycle?
9. Are shuffle-service or decommission issues delaying safe removal?

Do not infer the cause from `maxExecutors`; it controls scale-up ceiling, not
retention. Do not claim cache or checkpoint categorically prevents scale-down.
Their durability implications differ, but removal is a separate policy decision.

> **Production Insight**
> The key boundary is "Spark did not request removal" versus "Spark requested it
> and YARN did not complete it." Driver logs and YARN container events separate
> those cases.

<!-- -->

> **Interview takeaway**
> "I verify true idleness and timeout, then check whether Spark requested removal.
> If it did, I follow the container in YARN; if it did not, I inspect dynamic
> allocation state and executor eligibility."

---

## 18. Why YARN may not allocate more executors

Several independent constraints can block scale-up:

1. Spark has reached `maxExecutors`.
2. Cluster vcores are exhausted.
3. Cluster memory is exhausted.
4. The YARN queue has reached capacity or an application/user limit.
5. Other applications hold the resources.
6. No node can fit the executor's core + heap + overhead shape.
7. Node labels, unhealthy nodes, or decommissioning reduce eligible capacity.
8. Spark has not requested more yet because backlog criteria were not met.

Distinguish:

```text
Spark did not request more
    ≠
Spark requested more, but YARN could not allocate
```

Suppose:

```text
Cluster       100 vcores
Your app       60 cores
Other apps     20 cores
Reported free  20 cores
Executor shape 4 cores + 12 GB heap + overhead
```

CPU suggests room for five executors, but memory, queue headroom, or per-node fit
may allow fewer—or none. A resource request is multidimensional.

> **Production Insight**
> Capture Spark's requested/registered executor counts and YARN pending-container
> diagnostics together. Looking at only one side creates false conclusions.

<!-- -->

> **Interview takeaway**
> "I separate demand generation from allocation. First prove Spark requested
> executors; then inspect YARN queue, CPU, memory, other apps, node health, and
> whether the executor resource shape fits."

---

## 19. Partitions and usable cluster concurrency

Theoretical task slots:

```text
20 executors × 4 cores = ~80 concurrent tasks
```

But a stage with only 20 partitions has only 20 tasks, so at most 20 slots can
work. Sixty cores may remain idle. Conversely, 500 pending tasks provide ample
work; if only 40 run, the application probably has ten 4-core executors and must
either obtain more or accept waves.

Changing shuffle partitions from 200 to 1000:

- Creates more initial shuffle buckets/tasks for eligible stages.
- Does not create CPUs.
- Does not create executors.
- Does not force YARN to allocate capacity.

Trade-off:

| Too few partitions | Too many partitions |
| --- | --- |
| Idle slots; large tasks; more memory pressure and spill | Tiny tasks; scheduler overhead; many files/blocks |

The right count depends on bytes after filtering/partial aggregation, distribution
including skew, task overhead, available slots, and AQE. It is not a fixed
multiple that works for every query.

> **Production Insight**
> Partition count is useful parallelism only when both work and resources exist.
> Compare stage task count, pending tasks, registered slots, and bytes per task.

<!-- -->

> **Interview takeaway**
> "Partitions expose parallel work; executor cores provide slots. You need both.
> Increasing shuffle partitions can fix coarse tasks, but cannot make YARN give
> the application more CPU."

---

## 20. A production debugging framework

Use evidence in this order:

```text
Spark job is slow
  ↓
Which SQL query, job, and stage dominates?
  ↓
Which tasks dominate?
  ├── one/few huge tasks       → suspect hot-key skew
  ├── several larger tasks     → multiple hot keys / broader imbalance
  ├── all tasks similarly slow → overall I/O, CPU, memory, or capacity
  └── huge number tiny tasks   → file/partition overhead
  ↓
Does the Physical Plan contain Exchange?
  ↓
Inspect Shuffle Read / Shuffle Write by task
  ↓
Inspect Memory Bytes Spilled / Disk Bytes Spilled / Peak Execution Memory
  ↓
Classify memory failure: JVM heap or container overhead?
  ↓
Compare tasks, registered executors, active/idle status, and pending backlog
  ↓
Did dynamic allocation request more/removal?
  ↓
Did YARN approve? Check queue, resources, node fit, and other applications
```

Metrics to record:

- Task duration distribution: median, p95, and maximum.
- Input, output, shuffle read, and shuffle write per task.
- Memory bytes spilled and disk bytes spilled.
- Peak execution memory.
- Executor count over time; active, idle, requested, and removed executors.
- Failed tasks, retries, executor loss, and fetch failures.
- GC time where available.
- Initial and final SQL Physical Plans.

Configuration changes come **after** classification. Change one lever tied to one
hypothesis, then compare the same metrics.

> **Production Insight**
> Save task-level distributions, not only stage totals. Totals hide the one
> partition that determines wall-clock latency.

<!-- -->

> **Interview takeaway**
> "I move from query → stage → task distribution → shuffle → spill/memory →
> executor demand → YARN allocation. I tune only after locating the constrained
> layer."

---

## 21. Production scenarios

### Scenario A: 199 fast tasks, one 35-minute task

```text
200 tasks
199 finish in 40 seconds
1 finishes in 35 minutes
cluster has spare CPU and memory
```

First suspicion: extreme skew or partition imbalance. Compare that task's input,
shuffle read, spill, and peak memory with the median. Profile keys feeding the
partition. More executors cannot divide the one task; more executor memory is not
the first move.

### Scenario B: 180 fast tasks, 20 five-minute tasks

This can still be skew: multiple hot keys may map to several partitions, or the
source may be broadly imbalanced. Compare per-task input and shuffle read. If the
20 tasks all read proportionally more data, fix distribution; if bytes are equal
but runtime differs, inspect node health, spill, GC, and external I/O.

### Scenario C: 500 pending tasks but only 40 run

```text
10 executors × 4 cores = 40 active slots
dynamic allocation enabled
maxExecutors = 50
```

There is enough work. Do not increase shuffle partitions. Check whether Spark
requested more executors. If it did, inspect YARN CPU, memory, queue limits, other
applications, unhealthy nodes, and executor fit. If it did not, inspect backlog
timeouts and dynamic-allocation state.

### Scenario D: YARN memory kill with spare JVM heap

```text
executor.memory = 12 GB
executor.memoryOverhead = 2 GB
heap observed at 9 GB
YARN: container exceeded physical memory
```

Investigate Python workers, pandas/Arrow operations, native/direct memory, thread
stacks, and total process-tree memory. This is not evidence for increasing heap;
it is evidence that the container crossed its total boundary.

### Scenario E: 80 GB shuffle, 300 GB spill

```text
input = 500 GB
shuffle write = 80 GB
disk bytes spilled = 300 GB
```

Eighty gigabytes were redistributed—possibly reduced by partial aggregation.
Three hundred gigabytes were temporary execution spill. Investigate the plan's
need for the shuffle separately from large partitions, skew, aggregation state,
sorts, join build structures, and concurrent task pressure causing spill.

### Scenario F: 60 executors remain 30 minutes after idleness

```text
peak executors = 60
no active tasks, no cache
executorIdleTimeout = 60 seconds
```

Check effective dynamic-allocation configuration, driver removal requests,
executor timeline, and YARN container release events. Do not assume
`maxExecutors` retains them. If Spark never requested removal, inspect Spark-side
eligibility/state; if it did, inspect YARN/application-master lifecycle and logs.

> **Production Insight**
> Each scenario has a discriminating metric. State what evidence would falsify
> your first hypothesis; that is stronger than listing every possible fix.

<!-- -->

> **Interview takeaway**
> "The shape of task runtimes tells me where to start: one straggler means skew,
> uniform slowness means systemic work/capacity, and pending tasks with idle
> allocation headroom means inspect Spark requests and YARN—not partition count."

---

## 22. Interview mental models

1. Input partitions ≠ shuffle partitions ≠ Parquet row groups.
2. One task normally processes one partition.
3. `executor.cores` controls task concurrency, not fixed memory per task.
4. `spark.sql.shuffle.partitions` controls initial shuffle buckets, not CPU.
5. Shuffle = redistribution; spill = temporary disk use from memory pressure.
6. Join skew and aggregation skew are different.
7. AQE skew-join handling is not a generic `groupBy`-skew solution.
8. `maxExecutors` is a ceiling, not guaranteed capacity.
9. Spark requests; YARN allocates if resources and policies permit.
10. Cluster capacity ≠ application/queue capacity.
11. More executors do not guarantee linear speedup.
12. Diagnose first; tune second.

> **Production Insight**
> These are not slogans: each one prevents a specific class of production
> misdiagnosis.

<!-- -->

> **Interview takeaway**
> "I reason across data shape, exposed parallelism, executor slots, and resource
> allocation. Those are separate constraints, so I never use one metric as a
> universal fix."

---

## 23. Rapid-fire interview questions

### Q1. Five hundred pending tasks but only 40 running

Ten 4-core executors are registered, dynamic allocation is enabled, and a
developer proposes more shuffle partitions.

**Strong answer:** Forty running tasks exactly match the available slots. Five
hundred pending tasks prove the stage already has enough parallel work. I check
whether Spark requested more executors. If not, inspect backlog timeouts and
dynamic-allocation state. If yes, inspect YARN queue CPU/memory, other apps, node
health, and executor fit. More shuffle partitions only create more pending tasks.

**What the interviewer is testing:** Separation of partitions from capacity and
Spark demand from YARN allocation.

### Q2. Two of 200 tasks take 25 minutes

The other 198 finish in 30 seconds; the two stragglers have high shuffle read and
spill.

**Strong answer:** The distribution strongly indicates skewed shuffle partitions.
I compare their shuffle bytes and peak memory with the median, identify hot keys,
and determine whether this is join or aggregation skew. I use eligible AQE join
handling for the former; for a material aggregation hot key, reduce data or use
targeted two-stage aggregation/salting.

**What the interviewer is testing:** Recognition of skew and strategy-specific
remediation.

### Q3. A `groupBy` has one hot `customer_id`—what do you do?

**Strong answer:** Confirm the task impact and key frequency, determine whether
the key is legitimate or bad source data, and filter/reduce before the shuffle
where possible. If legitimate and materially affecting SLA or stability, use a
targeted two-stage aggregation with salt and then remove the salt. I do not salt
everything by default.

**What the interviewer is testing:** Evidence-led use of salting and awareness
that AQE skew join is not aggregation skew handling.

### Q4. Explain 500 GB input, 80 GB shuffle write, and 300 GB disk spill

**Strong answer:** Input, shuffle, and spill measure different things. Partial
aggregation can reduce 500 GB to 80 GB redistributed. The 300 GB is temporary
execution spill from buffers/state and may include repeated merge writes. I ask
why the plan moved 80 GB and separately why active partitions could not process
without 300 GB of spill.

**What the interviewer is testing:** Whether shuffle and spill are confused.

### Q5. YARN kills an executor while heap remains below its limit

**Strong answer:** That is a container physical-memory symptom, not automatically
a heap OOM. I inspect total process-tree use: Python/Arrow workers, direct/native
memory, JVM non-heap, and thread stacks. I then size overhead or change the
offending operation; blindly adding heap does not target the evidence.

**What the interviewer is testing:** JVM/container memory boundaries.

### Q6. Spark wants more executors but YARN refuses. What can block it?

**Strong answer:** Queue capacity, cluster vcores, cluster memory, other
applications, user/application limits, unhealthy or labelled nodes, and inability
to fit the executor's combined core/heap/overhead shape. I prove Spark made the
request before debugging YARN.

**What the interviewer is testing:** Multi-layer resource allocation.

### Q7. The application reaches `maxExecutors` and does not scale down

**Strong answer:** I verify true idleness and effective timeout settings, inspect
the Spark executor timeline and driver logs for removal requests, then follow
those containers in YARN. `maxExecutors` is only the scale-up ceiling; cache and
checkpoint semantics do not automatically explain retention.

**What the interviewer is testing:** Dynamic-allocation lifecycle and causal
debugging.

### Q8. The cluster has 100 cores, but the application runs only 20 tasks

**Strong answer:** The current stage may have only 20 partitions; the application
may have only 20 allocated slots; the queue may constrain it; or dynamic
allocation may not yet request more. I compare stage task count, pending tasks,
registered executors, and YARN allocation. Cluster total is not application
capacity.

**What the interviewer is testing:** Parallelism versus capacity.

### Q9. How can adding executors make a job slower?

**Strong answer:** The stage may lack partitions to use them; extra executors add
startup and scheduling overhead; more concurrent tasks can saturate S3/network or
local disk; smaller resource envelopes may increase spill; and contention on a
shared cluster can cause churn. Scaling is limited by the bottleneck, not executor
count.

**What the interviewer is testing:** Non-linear distributed-system scaling.

### Q10. Define cluster, YARN, container, executor, task, and partition

**Strong answer:** The cluster is physical capacity. YARN arbitrates it. A
container is YARN's allocated CPU/memory envelope. An executor is Spark's process
inside that envelope. A task is one stage's execution attempt for one partition.
A partition is the unit of distributed data/work the task processes.

**What the interviewer is testing:** Precise resource and execution vocabulary.

### Q11. Does AQE coalescing 200 partitions to 20 physically rewrite the shuffle?

**Strong answer:** Not necessarily. The 200 map-output partitions may already
exist. AQE can define 20 downstream task assignments, each reading multiple
existing shuffle partition ranges. Coalescing reduces downstream tasks without
implying a new reshuffle.

**What the interviewer is testing:** Runtime mechanics behind AQE terminology.

### Q12. Does cached data prevent dynamic allocation from removing an executor?

**Strong answer:** No categorical guarantee. Dynamic allocation can remove it;
cached blocks are lost and normally recomputed from lineage. Cached-executor
timeouts can influence policy, but cache is not executor durability.

**What the interviewer is testing:** Cache fault tolerance versus allocation
policy.

### Q13. Why can `collect_list` spill where `sum` does not?

**Strong answer:** `sum` keeps compact fixed-size state per group; `collect_list`
keeps growing state proportional to values in each group. Memory depends on group
count and state size, not only input bytes.

**What the interviewer is testing:** Aggregation-state reasoning.

### Q14. When would you change `spark.sql.shuffle.partitions`?

**Strong answer:** After observing post-shuffle tasks that are systematically too
large or too tiny and considering AQE's final coalescing. I size from actual
shuffle bytes, distribution, task overhead, and slots—not from input size alone.

**What the interviewer is testing:** Metric-driven partition tuning.

### Q15. One task is slow but reads the same bytes as its peers. Is that skew?

**Strong answer:** Byte skew is less likely. I inspect record count, expensive
data-dependent expressions, spill, GC, executor/node health, remote fetch delay,
and output latency. Runtime skew is a signal, not proof of key skew.

**What the interviewer is testing:** Ability to falsify a plausible diagnosis.

---

## Common misconceptions

| Claim | Correction |
| --- | --- |
| Every input file is split into `spark.sql.shuffle.partitions` pieces | File-scan and shuffle partitioning are independent |
| One Parquet row group equals one Spark partition/task | Row group is storage; partition/task is execution |
| A 4-core, 16 GB executor gives exactly 4 GB per task | Managed memory is shared and demand is unequal |
| More partitions create CPU | They expose work; executors/cores provide capacity |
| AQE coalescing rewrites all shuffle files | It can group existing partitions into fewer reads |
| AQE solves all skew | Skew-join handling is not generic aggregation-skew handling |
| Spill bytes are shuffle bytes | Spill is memory-pressure I/O; shuffle is redistribution |
| 100 GB input needs 100 GB RAM | Spark streams partitions; buffered state drives memory |
| `memoryOverhead` is Python-only | It includes all non-heap/container process memory |
| Cache prevents executor removal | Blocks can be lost and recomputed |
| `localCheckpoint` is durable | Local data plus truncated lineage can be unrecoverable |
| `maxExecutors=50` reserves 50 executors | It only caps Spark's request |
| Free cluster cores guarantee allocation | Queue, memory, policy, and node fit also apply |

## Revision notes

- Re-read Sections 3–4 until input partitions, shuffle partitions, and row groups
  are unambiguous.
- Be able to explain a YARN container kill without saying "increase executor
  memory."
- Practise the debugging chain from query to YARN without skipping directly to
  configuration.
- Keep join skew and aggregation skew as separate interview answers.

## Exercises

1. For a real Iceberg query, record planned scan partitions, initial shuffle
   partitions, final AQE partitions, task slots, and peak executors. Explain every
   difference.
2. Compare task-level shuffle read, spill, and duration for a balanced and a
   skewed stage. Write the evidence that would justify salting.
3. From YARN logs, classify three executor failures as heap OOM, container
   overhead, or node loss.
4. Run a controlled aggregation using `sum` and `collect_list`; compare peak
   execution memory and spill.
5. Trace one dynamic-allocation scale-up from pending tasks through executor
   request, YARN container allocation, executor registration, and task launch.

## Thought experiments

1. A cluster doubles in size but a job's single longest task is unchanged. Which
   bottlenecks could explain the result?
2. AQE coalesces 200 partitions into 20 tasks. Under what conditions might that
   improve runtime, and under what conditions might it create tasks that are too
   large?
3. Would increasing executor cores while keeping heap fixed help or hurt a
   spill-heavy aggregation? State the competing effects.
4. Design a safe policy for `localCheckpoint` on a dynamically allocated cluster.
5. Your queue reports free vcores but cannot allocate a 4-core executor. Construct
   three memory or node-fit explanations.

## Lesson 5 — Production Debugging Checklist

1. Identify the slow SQL query, job, and stage.
2. Read the initial and final Physical Plans; mark every `Exchange`.
3. Compare median/p95/max task duration, input, and shuffle bytes.
4. Classify one/few stragglers, a heavier group, uniform slowness, or tiny-task
   overhead.
5. Separate Shuffle Read/Write from Memory/Disk Bytes Spilled.
6. Check Peak Execution Memory, aggregation state shape, and partition size.
7. Distinguish JVM heap OOM from YARN container physical-memory kill.
8. Inspect cache in the Storage tab; distinguish `rdd_*`, `shuffle_*`, and
   temporary spill files.
9. Compare stage partitions with available executor task slots.
10. Check registered, requested, active, idle, and removed executors over time.
11. Prove whether Spark requested scale-up or scale-down.
12. If requested capacity was not delivered, inspect YARN queue, CPU, memory,
    other apps, node health, and executor fit.
13. Change one configuration only after writing a falsifiable hypothesis.
14. Re-measure the same task-level metrics after the change.

## Lesson 5 — Key Takeaways

- Planning, scheduling, execution, Spark capacity requests, and YARN allocation
  are separate layers.
- Input partitions, shuffle partitions, and Parquet row groups are different.
- One task normally processes one partition.
- Executors are Spark processes inside YARN resource containers—not the cluster.
- `executor.cores` controls concurrent task slots, not fixed memory per task.
- `spark.sql.shuffle.partitions` controls initial SQL shuffle buckets, not file
  splits or CPU.
- Narrow operations pipeline; wide dependencies create shuffle/stage boundaries.
- Shuffle is redistribution; spill is temporary memory-pressure I/O.
- AQE adapts eligible downstream work but cannot erase completed shuffle writes.
- AQE skew-join handling does not solve generic aggregation skew.
- Use targeted salting only for confirmed, material hot keys.
- Aggregation memory depends on groups and state size, not input size alone.
- Heap OOM and YARN container physical-memory kill require different diagnoses.
- Execution and storage share unified memory; execution may evict cache.
- Cache can recompute after loss; local checkpoint may not; durable checkpoint
  survives executor loss.
- Dynamic allocation's `maxExecutors` is a ceiling, not a reservation.
- Spark requests, YARN decides, and the physical cluster provides.
- Partitions expose parallelism; cores supply slots; both are required.
- More executors can expose a different bottleneck and need not scale linearly.
- Diagnose from query → stage → tasks → shuffle/spill → executors → YARN, then
  tune.

## Source references

Pinned to **Apache Spark 3.5.x**:

- `sql/core/.../execution/exchange/ShuffleExchangeExec.scala` — SQL shuffle
  exchange and partitioning.
- `sql/core/.../execution/adaptive/CoalesceShufflePartitions.scala` and
  `OptimizeSkewedJoin.scala` — AQE adaptations.
- `core/.../memory/UnifiedMemoryManager.scala` — execution/storage memory sharing.
- `core/.../ExecutorAllocationManager.scala` — dynamic-allocation decisions.
- `resource-managers/yarn/.../YarnAllocator.scala` — executor container requests.

## See also

- [Lesson 6 — EXPLAIN and physical plan reading](06-explain-and-physical-plan-reading.md)
  — pairing these mechanisms with `explain()` operators and Spark UI evidence.
- [Lesson 2 — RDD execution engine internals](02-rdd-execution-engine-internals.md)
  — partitions, dependencies, data locality, and task execution.
- [Lesson 3 — Spark SQL execution and Catalyst](03-spark-sql-execution-and-catalyst.md)
  — planning, `Exchange`, stages, and BlockManager attribution.
- [Lesson 4 — Spark joins and shuffle deep dive](04-spark-joins-and-shuffle-deep-dive.md)
  — join strategies, AQE join adaptation, and join skew.
- [Module 1 — Driver, executors, and worker nodes](../module-01-spark-architecture/03-driver-executors-and-worker-nodes.md).
- [Module 1 — Spark UI basics](../module-01-spark-architecture/11-spark-ui-basics.md).
- [Module 1 — Partitions](../module-01-spark-architecture/12-partitions.md).
- [Interview Companion — Lesson 5](../../02-interview-companion/module-02-apis-and-execution-internals/05-partitions-memory-dynamic-allocation-and-production-debugging.md).
- [Glossary](../../../90-reference/glossary.md).

## Terms introduced

- [Dynamic allocation](../../../90-reference/glossary.md#dynamic-allocation)
- [Execution memory](../../../90-reference/glossary.md#execution-memory)
- [Storage memory](../../../90-reference/glossary.md#storage-memory)
- [Unified memory model](../../../90-reference/glossary.md#unified-memory-model)
- [YARN](../../../90-reference/glossary.md#yarn)
