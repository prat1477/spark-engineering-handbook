---
title: "Lesson 4 — Spark joins and shuffle deep dive"
description: How Spark executes joins at scale — why joins shuffle, the four join strategies, Broadcast Hash Join and Sort Merge Join in depth, how Catalyst and AQE choose and rewrite plans, join skew, optimization, and production disk/UI diagnosis.
status: draft
audience: advanced
tags: [module-2, joins, shuffle, exchange, aqe, skew, broadcast-join, sort-merge-join]
owner: "@spark-handbook/maintainers"
created: 2026-08-10
updated: 2026-08-10
---

# Lesson 4 — Spark joins and shuffle deep dive

Joins are where Spark jobs get slow, where clusters run out of disk, and where
senior interviews spend most of their time.
[Lesson 3](03-spark-sql-execution-and-catalyst.md) established the execution
foundation — plans, Catalyst, `Exchange`, stages, and tasks. This lesson zooms
into the single most expensive thing a query usually does — **joining two large
distributed datasets** — and the
[shuffle](../../../90-reference/glossary.md#shuffle) that makes it possible.

## Overview

By the end you should be able to look at a slow 500 GB × 500 GB join in
production, read its physical plan and Spark UI, say *exactly* what is happening
to the bytes on disk and the network, and know which lever actually fixes it.

Everything connects back to one execution chain. We use it consistently for every
concept in this lesson:

```text
DataFrame API
   → Logical Plan     (unresolved → analyzed → optimized)
   → Catalyst         (rules + cost/stat-based choices; picks the join strategy)
   → Physical Plan    (SparkPlan: BroadcastHashJoinExec / SortMergeJoinExec / ...)
   → Exchange         (the physical operator that IS a shuffle)
   → Shuffle          (map-side write → network fetch → reduce-side read)
   → Stage            (a new stage begins at every Exchange)
   → Task             (one task per shuffle partition)
   → Executor         (runs tasks; writes/reads blockmgr-* files on local disk)
```

Version-pinned to **Apache Spark 3.5.x** with AQE on (the default since 3.2). The
running production context is your real cluster: **AWS EMR, 19 nodes, ~15
concurrent Spark apps, dynamic allocation (5–10 executors/app), 4 cores and
12 GB + 2 GB overhead per executor, `spark.sql.shuffle.partitions=200`, AQE with
partition coalescing and skew-join handling enabled.**

## Learning objectives

After this lesson you can:

- Explain from first principles why a join forces a shuffle, and why Spark
  *cannot* "just send matching partitions to the same executor."
- Identify all four join strategies from a physical plan and know when each fires.
- Explain [Broadcast Hash Join](../../../90-reference/glossary.md#broadcast-join)
  and [Sort Merge Join](../../../90-reference/glossary.md#sort-merge-join) down to
  what happens to the bytes.
- Explain how Catalyst chooses a strategy and how
  [AQE](../../../90-reference/glossary.md#adaptive-query-execution-aqe) rewrites it
  at runtime.
- Diagnose join [skew](../../../90-reference/glossary.md#data-skew) and choose
  between AQE skew handling and salting.
- Attribute a large local-disk footprint to shuffle vs. cache vs. checkpoint vs.
  spill — not just assume "it's the join."
- Optimize a large join and reason about a 500 GB × 500 GB join in production.

## A one-paragraph recap

From Lessons 2 and 3: an [action](../../../90-reference/glossary.md#action) creates a
[job](../../../90-reference/glossary.md#job); the DAG scheduler cuts the job into
[stages](../../../90-reference/glossary.md#stage) at shuffle boundaries; each stage
runs one [task](../../../90-reference/glossary.md#task) per
[partition](../../../90-reference/glossary.md#partition); a
[wide dependency](../../../90-reference/glossary.md#wide-dependency) requires a
shuffle. A join of two large tables is the canonical wide dependency.

---

## 1. Why joins cause shuffle

### A join is a data-distribution problem, not a matching problem

Matching two rows on a key is trivial *if they are on the same machine*. The hard
part of a distributed join is that **the two rows that must meet are almost never
on the same executor to begin with.**

Consider `orders JOIN customers ON customer_id`. Both tables were written and read
independently, so their rows are scattered across input partitions with no
relationship to `customer_id`:

```text
  orders partitions (by file/size)        customers partitions (by file/size)
  ┌───────────────┐                       ┌───────────────┐
  P0: cust 7,3,9   (executor A)           Q0: cust 3,1     (executor A)
  P1: cust 3,1,7   (executor B)           Q1: cust 9,7     (executor C)
  P2: cust 9,3     (executor C)           Q2: cust 3,7     (executor B)
  └───────────────┘                       └───────────────┘
  Rows for customer_id = 3 live in orders P0,P1,P2 AND customers Q0,Q2 —
  on THREE different executors. No executor can join key 3 locally.
```

To join, every row with `customer_id = 3` — from *both* tables — must end up on
the *same* executor. The only general way to guarantee that is to **re-partition
both tables by a deterministic function of the join key**, so identical keys land
in the same partition on both sides. That re-partitioning is the shuffle.

### Why Spark can't "just send the relevant partitions to the same executor"

This is a top interview question, so be precise. Spark cannot cheaply co-locate
matching data because:

1. **It doesn't know where a key lives without scanning.** Input partitions are
   organized by file/size, not by key. Finding "all partitions containing
   customer 3" requires reading the data — which is what the shuffle does anyway.
2. **A single input partition contains many keys.** You can't ship "the partition
   for key 3"; every partition holds a mix of keys. You must split each partition
   *by key* and route the pieces — again, a shuffle.
3. **Both sides must agree on placement.** Even if you moved one table, the other
   must use the *identical* partitioning function so key 3 from both sides meets.
   Making both sides agree on `hash(key) % N` is exactly co-partitioning.

The only way to avoid this at run time is to have **pre-arranged** the data so
matching keys are already co-located — that is what
[bucketing](../../../90-reference/glossary.md#bucketing) and broadcast do (more
later). Absent that, a shuffle is unavoidable.

### From DataFrame to Exchange: where the shuffle appears

Follow the execution chain. When you write:

```python
result = orders.join(customers, "customer_id")
```

- **Logical plan:** a `Join` node over two relations. No notion of shuffle yet.
- **Catalyst:** analyzes, optimizes (pushes filters/projections down), and picks a
  **physical** join operator based on sizes/stats (Section 7).
- **Physical plan:** if it chooses Sort Merge Join, it inserts an **`Exchange
  hashpartitioning(customer_id, 200)`** on *each* side. `Exchange` is the physical
  operator that performs a shuffle.
- **Shuffle / Stage / Task / Executor:** each `Exchange` ends a stage. The
  upstream ("map") tasks write shuffle files; the downstream ("reduce") tasks
  fetch and read them — one reduce task per shuffle partition.

```text
  df.explain(): the Exchange nodes ARE the shuffles

  == Physical Plan ==
  *(5) SortMergeJoin [customer_id], [customer_id], Inner
  :- *(2) Sort [customer_id ASC], false
  :  +- Exchange hashpartitioning(customer_id, 200)   ← shuffle of side A
  :     +- *(1) Filter / Scan orders
  +- *(4) Sort [customer_id ASC], false
     +- Exchange hashpartitioning(customer_id, 200)   ← shuffle of side B
        +- *(3) Filter / Scan customers
```

### How hash partitioning distributes records

Each side's map tasks compute `partitionId = hash(customer_id) % numPartitions`
for every row and write the row into the bucket for that partition. Because both
sides use the *same* function and the *same* `numPartitions`, key 3 from orders
and key 3 from customers both land in, say, partition 47 — now joinable locally by
the reduce task that owns partition 47.

```text
  MAP SIDE (per input partition, both tables)      REDUCE SIDE (per shuffle partition)
  for each row: bucket = hash(key) % 200           task 47 fetches bucket-47 blocks
  write row into local shuffle file, bucket N      from EVERY map task of BOTH tables,
  (shuffle_<id>_<map>_<reduce>.data + .index)      then joins orders47 ⋈ customers47
```

### Shuffle files: what actually hits the disk

The map side does not send rows over the network directly. It **writes them to
local disk first** as shuffle files, then reduce tasks fetch them. This is why
joins create the `blockmgr-*` directories full of `shuffle_*.data`/`.index` you
see on your EMR nodes. (The full mechanics and disk attribution are Section 2 and
Section 11.)

### Number of shuffle partitions ≠ amount of data shuffled

A crucial distinction the spec calls out, and a classic interview trap.

- **Amount of data shuffled (bytes)** = how much data must move: essentially all
  rows of both sides that survive map-side filters/projections (minus any
  map-side partial aggregation). It is a property of *your data and query*.
- **Number of shuffle partitions** (`spark.sql.shuffle.partitions`, default 200) =
  how many *buckets* those bytes are divided into. It is a property of
  *configuration*.

Reducing `spark.sql.shuffle.partitions` from 200 to 50 does **not** reduce total
shuffle bytes — the same rows still move. It just packs them into fewer, **larger**
partitions:

```text
  200 partitions: 40 GB shuffle → ~200 MB per partition   (200 reduce tasks)
   50 partitions: 40 GB shuffle → ~800 MB per partition   (50 reduce tasks)
  Total bytes moved: ~40 GB in BOTH cases. Only the per-task size changed.
```

Fewer partitions → bigger tasks → **more spill and OOM risk**, fewer parallel
tasks. More partitions → tiny tasks → scheduler overhead. To reduce *bytes*, you
must reduce *data*: filter/project earlier, pre-aggregate, or avoid the shuffle
(broadcast/bucketing). This is why AQE coalescing (which tunes partition *count*
after the fact) improves task sizing but never reduces total shuffle volume.

> **Production Insight**
> On your shared 19-node cluster, total shuffle *bytes* are what fill local disk
> and push a node to 90% and YARN-unhealthy. Tuning `shuffle.partitions` reshapes
> tasks but won't lower that footprint — reducing data (filters, projections,
> broadcast) will. Lead with data reduction, not partition-count tweaks.

<!-- -->

> **Interview takeaway**
> "A distributed join needs matching keys on the same executor, but inputs are
> partitioned by file, not by key — so Spark inserts an `Exchange` that
> hash-partitions both sides by the join key. That's the shuffle. Lowering
> `shuffle.partitions` changes bucket count, not bytes moved."

---

## 2. How a shuffle actually works (files, disk, and the two sides)

Because so many production symptoms (disk pressure, slow stages, one slow task)
are shuffle symptoms, it pays to know the mechanics precisely.

### Map side (shuffle write)

Every task in the stage *before* the `Exchange` is a **map task**. For each output
row it computes the target reduce partition, and writes the row to a local file,
grouped by reduce partition. In Spark's sort-based shuffle each map task produces:

- one **data file** `shuffle_<shuffleId>_<mapId>_0.data` containing all its output
  rows, ordered by reduce partition, and
- one small **index file** `.index` marking where each reduce partition's bytes
  begin.

```text
  Map task 12 output, bucketed by reduce partition:
  shuffle_9_12_0.data = [ part0 rows | part1 rows | ... | part199 rows ]
  shuffle_9_12_0.index = offsets so reduce task R can seek to its slice
```

If the sort buffer for a map task overflows its memory budget, it **spills** to
temporary files and merges them — spill is a *shuffle-write-side* cost, not a
separate feature (Section 11).

### Reduce side (shuffle read / fetch)

Every task in the stage *after* the `Exchange` is a **reduce task**. Reduce task
`R` must gather partition `R`'s slice from **every** map task's data file — a
many-to-many fetch over the network (or local disk if co-located):

```text
  reduce task 47 fetches slice 47 from map 0, map 1, ..., map N
  ┌────────┐ ┌────────┐          ┌────────┐
  │ map 0  │ │ map 1  │  ......   │ map N  │
  └───┬────┘ └───┬────┘          └───┬────┘
      └───────── all send their bucket-47 bytes ──────┐
                                                       ▼
                                              reduce task 47 (executor X)
```

This all-to-all fetch is why shuffle cost scales with data volume and why it is
sensitive to skew (one reduce task can receive far more than the others).

### The external shuffle service (why files outlive executors)

On YARN/EMR you typically run the **external shuffle service**: shuffle files are
served by a long-lived daemon on each node, not by the executor that wrote them.
That is what lets **dynamic allocation** remove idle executors without losing
their shuffle output, and lets a job survive executor loss without recomputing the
whole map stage. The trade-off: those files sit on **node-local disk** until the
job (or the shuffle) is done — which is exactly why your `blockmgr-*` directories
grow large mid-job.

> **Production Insight**
> A single `blockmgr-*` directory at ~55 GB with ~48 GB of `shuffle_*` files means
> a big shuffle is *in flight* on that node — normal for a large join/groupBy, but
> dangerous on a shared node near 90% disk. The fix is smaller shuffles (filter,
> broadcast, more partitions to spread bytes across nodes), not deleting files
> Spark still needs.

<!-- -->

> **Interview takeaway**
> "Shuffle = map tasks write local `shuffle_*.data`/`.index` files bucketed by
> reduce partition; reduce tasks fetch their bucket from every map task. On YARN
> the external shuffle service serves those files so dynamic allocation and
> executor loss don't discard them."

---

## 3. Spark's join strategies at a glance

Catalyst picks one of four physical join operators. Know all four; go deep on the
first two.

| Strategy | Shuffle? | How data moves | Memory need | Best when |
| --- | --- | --- | --- | --- |
| **Broadcast Hash Join (BHJ)** | No (broadcast only) | small side copied to every executor | small side must fit in executor memory | one side is small (< ~10–100 MB) |
| **Sort Merge Join (SMJ)** | Yes, both sides | hash-partition + sort both sides | streaming; spills to disk, not RAM-bound | both sides large |
| **Shuffled Hash Join (SHJ)** | Yes, both sides | hash-partition both; build hash map on one side | one shuffle partition's build side must fit in memory | medium side, no sort wanted |
| **Broadcast Nested Loop Join (BNLJ)** | No (broadcast) | broadcast one side; compare every pair | broadcast side in memory; O(n·m) CPU | non-equi joins / tiny inputs |

```text
  Decision sketch (simplified; AQE can override at runtime):
  is one side < autoBroadcastJoinThreshold?  ── yes ──▶ Broadcast Hash Join
        │ no
        ▼
  is it an equi-join?  ── no ──▶ Broadcast Nested Loop / Cartesian
        │ yes
        ▼
  prefer Sort Merge Join (default);  Shuffled Hash Join only if enabled/heuristics fit
```

<!-- -->

> **Interview takeaway**
> "Four strategies: Broadcast Hash Join (small side, no shuffle), Sort Merge Join
> (both large, shuffle+sort), Shuffled Hash Join (medium, shuffle+hash, no sort),
> Broadcast Nested Loop (non-equi/tiny). Interviews and prod are 90% BHJ vs SMJ."

---

## 4. Broadcast Hash Join

### The idea: move the small table, not the large one

If one side is small enough, you don't need to shuffle the huge side at all. Spark
**broadcasts** the small table — sends a full copy to every executor — and builds
an in-memory hash table from it. Each executor then streams its *local* partitions
of the large table and probes the hash table. No `Exchange` on the large side, so
no giant shuffle.

```text
  Small table (100 MB)                 Large table (500 GB)
        │  collected to driver               │  stays put — NO shuffle
        │  broadcast to all executors        │  read partition-by-partition
        ▼                                     ▼
  each executor builds a hash map      each executor probes the hash map
  { customer_id → row }                for every local large-table row
        └──────────────► local join, no network movement of the 500 GB ◄──┘
```

### Why this is dramatically cheaper

Compare the two ways to join 500 GB with 100 MB:

```text
  BROADCAST HASH JOIN                    SORT MERGE JOIN (if you didn't broadcast)
  small: 100 MB → broadcast              small: 100 MB → shuffle
  large: 500 GB → NO shuffle             large: 500 GB → SHUFFLE (write+read 500 GB!)
  network ≈ 100 MB × (#executors)        network ≈ ~500 GB across the cluster
  no sort, no reduce stage               sort both sides + reduce stage
```

Broadcasting a copy of 100 MB to, say, 50 executors moves ~5 GB total — versus
shuffling 500 GB. That is why BHJ is the single biggest join win when it applies.

### How the small relation reaches executors, and what a "hash relation" is

Execution chain view:

1. Catalyst inserts a `BroadcastExchangeExec` on the small side (a broadcast, not
   a shuffle).
2. The driver collects the small side and builds a **`HashedRelation`** — a
   compact hash map from join key to matching rows.
3. That hash relation is shipped once to each executor (via the broadcast
   mechanism) and cached in the executor's memory (`BlockManager`, broadcast
   block).
4. `BroadcastHashJoinExec` on each executor probes the `HashedRelation` for each
   row of its local large-side partition. This is a **narrow** dependency on the
   large side — it pipelines inside the stage, no stage boundary.

### Controls, and the danger

- **`spark.sql.autoBroadcastJoinThreshold`** (default **10 MB**): if Catalyst's
  size estimate for a side is below this, it auto-broadcasts. Set to `-1` to
  disable auto-broadcast.
- **Manual hint:** `orders.join(broadcast(dim), "k")` forces a broadcast
  regardless of the estimate.
- **Broadcast memory pressure:** the small side is held **in driver memory** (to
  build) and **in every executor's memory** (to probe). Broadcasting a "small"
  table that is actually 2 GB means 2 GB in the driver *and* 2 GB on every
  executor — a fast path to driver or executor **OOM**.
- **When the "small" table isn't small:** estimates can be wrong (no stats, deep
  filters, compressed-vs-in-memory size). A table that is 8 MB on disk can be
  hundreds of MB as deserialized JVM objects. Forcing `broadcast()` on it OOMs
  executors. AQE mitigates by only converting to BHJ using *runtime* sizes
  (Section 8).

### Three "broadcast" terms people conflate

| Term | What it is |
| --- | --- |
| **Broadcast variable** | A user API (`sc.broadcast(x)`) to ship a read-only value (a lookup dict, model) to executors. General-purpose. |
| **Broadcast join** | A join *strategy* where Spark broadcasts one table to avoid shuffling the other. |
| **Broadcast hash relation** | The *data structure* (`HashedRelation`) built from the broadcast side and probed during a broadcast join. |

> **Production Insight**
> On your cluster, broadcast is the first thing to try for dimension joins (small
> reference tables). But the small side lives in **executor 12 GB heap** *and* the
> driver — a mis-sized broadcast is a common OOM. Keep `autoBroadcastJoinThreshold`
> conservative and prefer AQE's runtime conversion over blind `broadcast()` hints
> on tables whose size you don't control.

<!-- -->

> **Interview takeaway**
> "Broadcast Hash Join ships a copy of the small side to every executor as a hash
> relation and probes it against the un-shuffled large side — trading a small
> broadcast for avoiding a huge shuffle. It OOMs if the 'small' side isn't
> actually small, because it sits in the driver and every executor's memory."

---

## 5. Sort Merge Join

When both sides are large, neither can be broadcast, so both must be
**co-partitioned by the join key** (shuffled) and then joined. Sort Merge Join is
Spark's default for large equi-joins.

### Step by step: 500 GB ⋈ 700 GB on `customer_id`

```text
  Table A (500 GB)                         Table B (700 GB)
     │ Exchange hashpartitioning(          │ Exchange hashpartitioning(
     │   customer_id, 200)                 │   customer_id, 200)
     ▼   ── SHUFFLE (write+read) ──        ▼   ── SHUFFLE (write+read) ──
  A repartitioned by customer_id        B repartitioned by customer_id
     │ Sort within each partition          │ Sort within each partition
     ▼                                     ▼
  A_p sorted by customer_id             B_p sorted by customer_id
     └──────────────► SortMergeJoin (merge two sorted streams) ◄──────────┘
                       partition p of A ⋈ partition p of B
```

Both sides are shuffled because neither was already partitioned by `customer_id`.
After the shuffle, partition `p` of A and partition `p` of B contain exactly the
same set of keys, so they can be joined independently and in parallel.

### Why sort, and how merge works

Within each shuffle partition, both sides are **sorted by the join key**. Then the
join is a linear **merge** of two sorted streams — advance whichever side has the
smaller key, emit matches when keys are equal:

```text
  A_p (sorted): 3 3 7 9 ...        B_p (sorted): 3 7 7 9 ...
  merge: keyA=3,keyB=3 → emit (3,·)(3,·); advance
         keyA=7,keyB=7 → emit matches; advance
         keyA=9,keyB=9 → emit; ...  (single pass, O(n+m))
```

### Why SMJ scales to huge tables

The critical property: **SMJ never needs a whole side in memory.** Sorting spills
to disk when needed, and the merge streams both sides row by row. So a 500 GB ×
700 GB join runs on executors with 12 GB heaps — it just uses **local disk** for
shuffle files and sort spill. That is the point of SMJ: it trades memory for disk
and CPU (the sort).

### The production symptoms SMJ creates

Because SMJ shuffles and sorts both large sides, it is exactly what produces the
symptoms in your cluster:

- **Large `shuffle_*` files** in `blockmgr-*` — both sides' shuffle output on local
  disk.
- **Long-running stages** — the sort and the all-to-all fetch dominate.
- **Disk pressure** — shuffle write + sort spill can be a large multiple of input
  if partitions are big.
- **One very slow task** — if a key is skewed, its reduce partition is huge
  (Section 9).

> **Production Insight**
> A 500 GB × 700 GB SMJ can write well over 1 TB of shuffle+spill across the
> cluster. Spread across 19 nodes that may be fine; concentrated (few executors,
> skew, `shuffle.partitions` too low) it pushes individual nodes to 90% and
> YARN-unhealthy. More/appropriately-sized shuffle partitions spread bytes across
> more nodes even though total bytes stay the same.

<!-- -->

> **Interview takeaway**
> "Sort Merge Join shuffles both sides by the join key so identical keys
> co-locate, sorts each partition, then merges the two sorted streams in one pass.
> It scales because it streams and spills to disk instead of needing a side in
> memory — at the cost of heavy shuffle and sort disk usage."

---

## 6. Shuffled Hash Join and Broadcast Nested Loop Join (moderate depth)

### Shuffled Hash Join (SHJ)

Like SMJ, SHJ **shuffles both sides** by the join key. But instead of sorting,
each reduce task builds an **in-memory hash table** from one side (the smaller
"build" side) of its partition and probes it with the other ("stream") side.

- **Pros:** no sort (cheaper CPU) when the per-partition build side fits in memory.
- **Cons:** if the build side of a partition doesn't fit, it can OOM — SMJ's sort
  degrades to disk gracefully; SHJ does not.
- **When:** Spark prefers SMJ by default; SHJ is chosen only when it is confidently
  cheaper (a side small enough per partition but too big to broadcast). It is
  gated by heuristics and `spark.sql.join.preferSortMergeJoin` (default true).

### Broadcast Nested Loop Join (BNLJ)

The fallback for joins with **no equality condition** (e.g. `a.x < b.y`, or a
cross join with a filter). It broadcasts one side and, for each row of the other,
scans the broadcast side — **O(n·m)** comparisons.

- **When:** non-equi joins, or tiny inputs where correctness matters more than
  cost.
- **Danger:** on non-tiny inputs it is catastrophically slow (quadratic). Seeing
  `BroadcastNestedLoopJoin` or `CartesianProduct` in a plan over large data is a
  red flag — usually a missing/rewritable join condition.

<!-- -->

> **Interview takeaway**
> "Shuffled Hash Join = shuffle both sides then hash-probe per partition (no sort,
> but risks OOM if the build side doesn't fit). Broadcast Nested Loop = the
> fallback for non-equi joins, O(n·m) — fine for tiny inputs, disastrous for large
> ones."

---

## 7. How Spark chooses a join strategy

The join operator is chosen during **physical planning** (Catalyst), then possibly
**changed at runtime** by AQE.

### What Catalyst uses

1. **The logical join** and its condition — is it an equi-join? Equi-joins can use
   BHJ/SMJ/SHJ; non-equi falls back to BNLJ/Cartesian.
2. **Size estimates / statistics.** Catalyst estimates each side's size from table
   stats (row count, size) and the plan (filters, projections). If a side's
   estimate < `spark.sql.autoBroadcastJoinThreshold` (default 10 MB), it picks
   **BHJ**.
3. **Cost-based considerations.** With
   [CBO](../../../90-reference/glossary.md#catalyst) (`spark.sql.cbo.enabled`) and
   `ANALYZE TABLE ... COMPUTE STATISTICS`, estimates improve, which changes join
   ordering and strategy selection.
4. **Defaults.** For two large equi-join sides, SMJ is the default
   (`preferSortMergeJoin=true`).

### Why statistics matter so much

The strategy hinges on *estimated* sizes. If stats are missing or stale, Catalyst
may:

- **Under-estimate** and broadcast something too big → OOM.
- **Over-estimate** and pick SMJ when BHJ would have been far cheaper → needless
  500 GB shuffle.

This is why `ANALYZE TABLE`/accurate stats (and, for Iceberg, healthy table
metadata) materially change plans. Iceberg exposes file/row counts and column
stats that Spark uses for these estimates and for data skipping.

### The plan you see is not necessarily the plan that runs

With AQE enabled, `df.explain()` shows the **initial** physical plan. The plan
that *actually executes* can differ, because AQE re-plans using real runtime
statistics after each shuffle. Always confirm the **final** plan in the Spark UI
(SQL tab), not just `explain()`.

<!-- -->

> **Interview takeaway**
> "Catalyst picks the join from the logical condition and size estimates:
> under-threshold → broadcast, else Sort Merge Join by default. Because it's
> estimate-driven, stale stats cause bad choices — and with AQE the executed plan
> can differ from `explain()`."

---

## 8. AQE and joins

[Adaptive Query Execution](../../../90-reference/glossary.md#adaptive-query-execution-aqe)
(`spark.sql.adaptive.enabled=true`, default in 3.2+) lets Spark **re-optimize
between stages using the actual sizes of completed shuffles** — the estimates
Catalyst had to guess are now known.

### The three things AQE does to joins

1. **Convert Sort Merge Join → Broadcast Hash Join.** After the shuffle, if AQE
   sees a side's *actual* size is below
   `spark.sql.adaptive.autoBroadcastJoinThreshold`, it switches to BHJ — avoiding
   the sort/merge even though the initial plan said SMJ. This rescues cases where
   pre-run estimates were too pessimistic.
2. **Coalesce shuffle partitions.** The static 200 partitions are often wrong for
   the real data. AQE merges small adjacent partitions toward
   `spark.sql.adaptive.advisoryPartitionSizeInBytes` (default 64 MB), so you get
   fewer, right-sized reduce tasks. (This tunes task *size/count*, not total
   bytes.)
3. **Skew join handling.** AQE detects partitions far larger than the median and
   **splits** them into sub-partitions so the hot key's work is parallelized
   (Section 9).

### Normal execution vs. AQE

| Aspect | Without AQE | With AQE |
| --- | --- | --- |
| Plan | fixed at compile time from estimates | re-optimized per stage from runtime stats |
| Join strategy | final at planning | SMJ can flip to BHJ at runtime |
| Shuffle partitions | static (200) | coalesced to advisory size |
| Skew | one giant task; you must salt manually | large partitions auto-split |
| `explain()` | matches execution | shows *initial* plan; UI shows *final* |

### Reading it in the Spark UI

In the SQL tab you'll see an **`AdaptiveSparkPlan`** node. Expand it to compare:

```text
  AdaptiveSparkPlan (isFinalPlan=true)
   ├─ initial plan:  SortMergeJoin  ...  Exchange(200)
   └─ final plan:    BroadcastHashJoin  ...  (coalesced to 37 partitions,
                                              skewed partition 47 split into 5)
```

The gap between "initial" and "final" is AQE at work — and the first place to look
when the plan you expected isn't what ran.

> **Production Insight**
> Your cluster already has AQE, coalescing, and skew-join enabled — good defaults.
> The remaining wins are usually *data* wins (filter/broadcast) and making sure
> stats/metadata are healthy so AQE has good numbers to act on. Don't disable AQE
> to "get a predictable plan"; instead read the final plan in the UI.

<!-- -->

> **Interview takeaway**
> "AQE re-optimizes between stages using real shuffle sizes: it can flip Sort Merge
> Join to Broadcast Hash Join, coalesce the 200 shuffle partitions to right-sized
> ones, and split skewed partitions. That's why the executed plan can differ from
> `explain()`."

---

## 9. Join skew

### What skew is and why one key wrecks a stage

[Data skew](../../../90-reference/glossary.md#data-skew) is an uneven key
distribution. After hash partitioning, all rows for a hot key land in **one**
reduce partition — and one partition is processed by **one task on one core**:

```text
  customer_id = A → 50,000,000 rows
  customer_id = B → 10 rows
  customer_id = C → 20 rows

  after hash partitioning (200 partitions):
  Partition 1 →  100 MB   task finishes in ~10s
  Partition 2 →  120 MB   task finishes in ~12s
  Partition 3 → 15 GB     ← all of key A; ONE task runs for 30 min  (straggler)
```

Because a task is the unit of parallelism and equals one partition, you **cannot**
parallelize the hot partition (pre-AQE). 199 tasks finish in 2 minutes; task 3
runs for 30 minutes and holds the whole stage — and the whole job — hostage. That
one task's executor also carries the disk/memory load of 15 GB (spill, shuffle
read), so one **node** becomes a hotspot.

### Why "one task takes 30 minutes while 199 finish in 2"

That is the signature of skew: **max task time ≫ median task time** in the same
stage. It is not "slow cluster" or "too few executors" — adding executors leaves
the hot partition on a single core. The fix must **split the hot key's work**.

### How to see skew in the Spark UI

- **Stages tab → the join's reduce stage → Tasks:** sort by Duration and by
  Shuffle Read Size. A few tasks with 10–100× the median → skew.
- **Summary metrics:** Max vs. 75th percentile vs. Median for Duration and Shuffle
  Read. A large Max/Median ratio is the tell.
- **SQL tab:** a `SortMergeJoin` whose one stage lingers after others complete.

### AQE skew join handling

With `spark.sql.adaptive.skewJoin.enabled=true` (on in your cluster), AQE detects
a partition that is both larger than
`skewedPartitionThresholdInBytes` (default 256 MB) **and** more than
`skewedPartitionFactor` (default 5) × the median, and **splits** it into several
sub-partitions, replicating the matching rows from the other side:

```text
  before: reduce partition 3 = 15 GB  (one task, 30 min)
  after AQE skew split:
    3a = 3 GB   3b = 3 GB   3c = 3 GB   3d = 3 GB   3e = 3 GB   (five parallel tasks)
    (the other side's key-A rows are replicated to each sub-partition)
```

This turns one 30-minute task into several parallel tasks — usually the cleanest
fix, and free since it's already enabled.

### Salting: when and the trade-offs

When AQE skew handling isn't enough (extreme skew, or a skew AQE can't split well,
or aggregations), **salting** manually spreads a hot key across N buckets by
appending a random suffix to the key, joining on the salted key, then removing the
salt:

```text
  hot key A → A_0, A_1, ..., A_(N-1)   (salt the large side)
  small/other side: EXPLODE each A row into A_0..A_(N-1)  (replicate)
  join on salted key → N partitions share key A's work → drop salt
```

Trade-offs: salting **replicates** the other side's matching rows N times
(more data, more shuffle), adds query complexity, and requires you to know which
keys are hot. Prefer AQE skew handling first; reach for salting only when it
isn't sufficient.

### Balanced vs. skewed join

| Aspect | Balanced join | Skewed join |
| --- | --- | --- |
| Partition sizes | roughly equal | one/few huge partitions |
| Task durations | tight around median | max ≫ median (straggler) |
| Bottleneck | whole stage scales with cores | one task/core/node |
| Disk/memory | spread across nodes | concentrated on hot node |
| Fix | normal tuning | AQE skew split; salting if needed |

> **Production Insight**
> A skewed join is a common cause of one EMR node hitting 90% disk while others
> are idle: the hot partition's shuffle read + spill lands on one node. Check
> Max/Median task metrics before assuming the cluster is undersized — the fix is
> splitting the key, not adding nodes.

<!-- -->

> **Interview takeaway**
> "Skew = one key dominates, so after hash partitioning its rows fill one reduce
> partition, and one task on one core does all the work — max task time ≫ median.
> AQE skew join splits the big partition into parallel sub-tasks; salting spreads a
> hot key manually at the cost of replicating the other side."

---

## 10. Join optimization techniques

Ordered roughly by impact. All reduce either **bytes shuffled** or **skew**.

### Reduce data before the shuffle

- **Filter before join, not after.** A filter that removes 90% of rows should run
  *before* the join so only 10% is shuffled. Catalyst pushes filters down when it
  can, but write it explicitly and don't hide predicates behind UDFs.

```text
  BAD:  large ⋈ large  → filter        (shuffle 100% of both sides, then drop rows)
  GOOD: filter(large)  → ⋈ → ...        (shuffle only surviving rows)
```

- **Project only needed columns before join.** Shuffle cost is bytes, and bytes
  include columns you never use. `select` the join key + needed columns first;
  with columnar Iceberg/Parquet this also prunes I/O.

### Avoid the shuffle entirely

- **Broadcast genuinely small tables** (dimension/reference). Turns SMJ into BHJ.
- **Bucketing / data layout.** Two tables [bucketed](../../../90-reference/glossary.md#bucketing)
  on the join key by the same number of buckets are already co-partitioned — the
  join skips the shuffle. Useful for repeated joins on the same key. (Iceberg
  bucket partitioning / sorted layout can play a similar role for recurring
  joins.)

### Don't create extra shuffles

- **Avoid unnecessary `repartition`.** A manual `repartition(col)` before a join
  Spark would have shuffled anyway just adds a second shuffle. Let the join insert
  its own `Exchange`.
- **Reuse a single shuffle.** Joining and then aggregating on the *same* key can
  share one partitioning; avoid re-shuffling between them.
- **Avoid unnecessary materialization/caching** of data used once — cache costs
  disk/memory (Section 11) without payback unless reused.

### Handle skew and sizing

- Enable AQE (skew + coalescing) — already on for you.
- Salt extreme hot keys if AQE isn't enough.
- Size `shuffle.partitions`/advisory size so per-task bytes are reasonable and
  bytes spread across nodes.

### Why filter-before-join can be a 10× win

```text
  events: 1 TB, filter keeps 5%.  dim: 50 GB.
  filter after join:  shuffle ~1 TB events + 50 GB dim, THEN drop 95%.
  filter before join: shuffle ~50 GB events + 50 GB dim.  → ~10× less shuffle.
```

Same result; an order of magnitude less disk and network. This single reordering
often matters more than any config.

> **Production Insight**
> On a shared cluster the cheapest join is the one that shuffles the least. Your
> highest-leverage habits: filter/project before joins, broadcast true dimensions,
> and keep Iceberg table stats/metadata healthy so Catalyst and AQE estimate well.
> Config tweaks come after data reduction.

<!-- -->

> **Interview takeaway**
> "Optimize joins by shrinking what gets shuffled: filter and project before the
> join, broadcast small sides, bucket/lay out data to skip shuffles, avoid extra
> `repartition`, and handle skew with AQE or salting. `filter → join` beats
> `join → filter` because you shuffle far fewer rows."

---

## 11. Production debugging: is it really the join, and where's the disk going?

The spec's most important practical demand: **don't assume every disk problem is a
join.** Local disk on your EMR nodes fills from several distinct sources. Learn to
attribute it.

### Systematic approach for a slow join

1. **Read the physical plan** (`explain("formatted")` and the SQL tab). Find the
   join operator and the `Exchange` nodes.
2. **Identify the strategy** — BHJ, SMJ, SHJ, BNLJ. BNLJ/Cartesian over large data
   is an immediate red flag.
3. **Check Shuffle Read / Shuffle Write** on the join's stages. Big numbers → big
   shuffle; can you broadcast or filter to shrink it?
4. **Check task duration distribution** — Max vs. Median in the reduce stage.
5. **Max ≫ Median → skew** (Section 9). Look at Shuffle Read per task.
6. **Check spill** (memory and disk spill columns). Large spill → partitions too
   big; raise partition count / lower advisory size, or reduce data.
7. **Check executor memory** — GC time, OOM/`ExecutorLostFailure` in logs.
8. **Check disk usage** and *which files* (below).
9. **Check whether broadcasting is possible** — is one side actually small at
   runtime (see AQE final plan)?
10. **Check whether filters/projections can move earlier.**

### Attributing a large local-disk footprint

Different consumers write different files under the executor's local dirs. Use the
filename prefix and the matching UI tab:

| Source | On-disk signature | Spark UI evidence | Lifetime |
| --- | --- | --- | --- |
| **Shuffle** | `blockmgr-*/.../shuffle_*.data` / `.index` | Stages: Shuffle Write/Read; SQL: `Exchange` | until shuffle unreferenced / job (or app, with ESS) ends |
| **Cache / persist** (disk) | `blockmgr-*/.../rdd_*` blocks | **Storage tab** shows cached RDDs/tables + size | until `unpersist` / eviction / app ends |
| **Checkpoint** | files in the **checkpoint dir** (HDFS/S3 for reliable; local for `localCheckpoint`) | no Storage entry; `checkpoint()` in code | reliable: until you delete; local: executor-lifetime |
| **Spill** | `temp_shuffle_*` / `temp_local_*` (sort/agg overflow) | Stages: **Spill (memory/disk)** columns | transient — deleted when the task finishes |
| **Other temp** | broadcast temp, Python worker files, event logs | — | task/app scoped |

Reading the table in practice:

- **Storage tab non-empty and large** → your disk is **cache/persist**, not the
  join. Look for `.persist(MEMORY_AND_DISK)` / large persisted RDDs.
- **Big Shuffle Write, empty Storage tab** → it's **shuffle** (a join/groupBy).
- **Big Spill columns** → memory pressure in a stage (**spill**), often from
  oversized partitions or skew — fix sizing/skew, not disk size.
- **Disk grows but Shuffle/Storage/Spill are modest** → look at **checkpoint dir**
  and other temp (streaming state, event logs).

```text
  quick triage on a node at 90% disk:
  ls blockmgr-*/  → mostly shuffle_*  → SHUFFLE (in-flight join/agg)
                  → mostly rdd_*      → CACHE/PERSIST (check Storage tab, unpersist)
  many temp_*     → SPILL (transient; a stage is over budget → fix sizing/skew)
  growth off local disk (in HDFS/S3 dir) → CHECKPOINT
```

### The 55 GB blockmgr example

Your observed `blockmgr-*` at ~55 GB with ~48 GB `shuffle_*` files is
**shuffle-dominated** — a large join or groupBy is mid-flight on that node. That's
expected for big SMJ; the concern is only that it's on a shared node near 90%.
Levers: shrink the shuffle (filter/project/broadcast), spread bytes across more
nodes (appropriate partition count), and ensure skew isn't concentrating one hot
partition on that node. If instead the 55 GB were mostly `rdd_*`, the culprit would
be **cache/persist**, and the fix would be `unpersist` or a lighter storage level —
a completely different action. That is why attribution matters.

> **Production Insight**
> Establish causality before acting: a node at 90% could be a healthy large
> shuffle, a forgotten `persist`, runaway spill from skew, or checkpoint files.
> Each has a different fix, and "reduce `shuffle.partitions`" helps none of them
> (it can worsen spill). Read the Storage tab + Shuffle/Spill metrics first.

<!-- -->

> **Interview takeaway**
> "I attribute local-disk pressure by file prefix and UI tab: `shuffle_*` +
> Shuffle Write = a join/groupBy shuffle; `rdd_*` + Storage tab = cache/persist;
> `temp_*` + Spill columns = spill from oversized/skewed partitions; checkpoint
> dir = checkpointing. Only then do I pick the fix."

---

## Common misconceptions

| Claim | Why it's wrong |
| --- | --- |
| "Reducing `spark.sql.shuffle.partitions` reduces shuffle data." | It changes bucket *count*, not bytes moved; fewer/bigger partitions can worsen spill. |
| "Spark could just send matching partitions to the same executor." | Inputs are partitioned by file, not key; finding/co-locating keys *is* the shuffle. |
| "Broadcast is always faster." | Only if the small side truly fits in driver+executor memory; otherwise it OOMs. |
| "The `explain()` plan is what runs." | With AQE, `explain()` is the *initial* plan; the UI shows the *final* one. |
| "A slow join means we need more executors." | If it's skew, more executors don't help one hot task; split the key instead. |
| "Big `blockmgr-*` = the join is broken." | Large shuffle files are normal mid-join; the question is disk headroom and skew. |
| "All local disk usage is shuffle." | It may be cache/persist (`rdd_*`), spill (`temp_*`), or checkpoint — attribute first. |
| "Sort Merge Join needs a side in memory." | No — it sorts (spilling to disk) and streams; that's why it scales. |
| "`repartition` before a join helps." | Usually adds a redundant shuffle; the join inserts its own `Exchange`. |

---

## Revision notes — things to memorize

- **Execution chain:** DataFrame → Logical Plan → Catalyst → Physical Plan →
  Exchange → Shuffle → Stage → Task → Executor. A new stage starts at every
  `Exchange`; one task per shuffle partition.
- **Join needs co-location:** matching keys must share an executor → hash-partition
  both sides by the key → that's the shuffle.
- **Bytes vs. partitions:** `shuffle.partitions` sets bucket count, not bytes. To
  cut bytes, cut data (filter/project/broadcast/pre-agg).
- **Four strategies:** BHJ (small side, no shuffle), SMJ (both large, shuffle+sort,
  default), SHJ (medium, shuffle+hash, no sort), BNLJ (non-equi/tiny).
- **`autoBroadcastJoinThreshold`** default **10 MB**; broadcast side lives in
  driver *and* every executor memory.
- **SMJ scales** because it streams + spills to disk; it does *not* need a side in
  RAM.
- **AQE** (runtime): SMJ→BHJ conversion, partition coalescing (advisory 64 MB),
  skew split (>256 MB and >5× median). `explain()` = initial; UI = final.
- **Skew signature:** max task time ≫ median; one hot partition/task/node. Fix with
  AQE skew split, then salting.
- **Disk attribution:** `shuffle_*` = shuffle; `rdd_*` = cache; `temp_*` = spill;
  checkpoint dir = checkpoint. Match to Storage/Shuffle/Spill in the UI.
- **`filter → join` ≫ `join → filter`** when the filter is selective.

---

## Top 15 interview questions and model answers

**1. Why does a join cause a shuffle?**
Because the two rows that must match are almost never on the same executor —
inputs are partitioned by file/size, not by join key. To make identical keys meet,
Spark inserts an `Exchange` that hash-partitions both sides by the join key
(`hash(key) % numPartitions`), so key K from both tables lands in the same reduce
partition. That redistribution is the shuffle.

**2. Why can't Spark just send the matching partitions to the same executor?**
It doesn't know where a key lives without scanning, each input partition holds
many keys mixed together, and both sides must agree on the *same* partitioning
function. Splitting every partition by key and routing the pieces to a common
placement *is* the shuffle. The only way to avoid it is to pre-arrange data
(bucketing) or broadcast one side.

**3. What is a Broadcast Hash Join?**
Spark ships a full copy of the small side to every executor, builds an in-memory
hash relation (key → rows), and probes it with the un-shuffled large side. No
`Exchange` on the large side, so no big shuffle — you trade a small broadcast for
avoiding a huge one.

**4. When would you use a broadcast join?**
When one side is small enough to fit comfortably in driver and executor memory
(default auto-broadcast < 10 MB; larger with a hint if you're sure). Classic case:
a large fact table joined to a small dimension/reference table.

**5. Why can broadcasting cause OOM?**
The broadcast side is materialized in **driver** memory (to build) and in **every
executor's** memory (to probe), and deserialized JVM size can be many times the
on-disk size. A mis-estimated or forced broadcast of a not-actually-small table
exhausts the driver or executor heap.

**6. What is a Sort Merge Join?**
For two large sides: hash-partition (shuffle) both by the join key, sort each
partition by the key, then merge the two sorted streams in a single linear pass,
emitting matches. It's Spark's default for large equi-joins.

**7. Why is Sort Merge Join suitable for large tables?**
It never needs a whole side in memory: sorting spills to disk and the merge streams
row by row. So it joins 500 GB × 700 GB on 12 GB executors, using local disk for
shuffle and sort spill — trading memory for disk and CPU.

**8. How does Spark choose a join strategy?**
At physical planning: equi vs. non-equi condition, then size estimates/stats. If a
side's estimate is under `autoBroadcastJoinThreshold` → BHJ; otherwise SMJ by
default (SHJ only when heuristics favor it; BNLJ for non-equi). It's
estimate-driven, so stats quality matters.

**9. What is AQE?**
Adaptive Query Execution re-optimizes the query **between stages using actual
runtime statistics** from completed shuffles, instead of relying only on
compile-time estimates. Default-on since Spark 3.2.

**10. How does AQE optimize joins?**
Three ways: convert Sort Merge Join to Broadcast Hash Join when a side's *real*
size is small, coalesce the static shuffle partitions to a right-sized count, and
split skewed partitions into parallel sub-tasks. This is why the executed plan can
differ from `explain()`.

**11. What is data skew?**
An uneven key distribution where one/few keys have vastly more rows. After hash
partitioning, those rows fill one reduce partition, which one task on one core must
process — so that task straggles while the rest finish.

**12. How do you diagnose a skewed join?**
In the Spark UI's reduce stage, compare **Max vs. Median** task Duration and
Shuffle Read. A Max many times the Median, with one lingering task, is skew — not
an undersized cluster.

**13. How would you optimize a 500 GB × 500 GB join?**
Confirm neither side is broadcastable; filter and project both sides before the
join to cut shuffle bytes; make sure it's an equi-join so SMJ applies; ensure AQE
(coalescing + skew) is on and stats are healthy; size shuffle partitions so
per-task bytes are reasonable and spread across nodes; if a key is hot, rely on AQE
skew split or salt it. Expect heavy shuffle+spill to local disk — plan disk
headroom.

**14. Why can one task take 30 minutes while the other 199 finish in 2?**
Skew: one hot key's rows all hashed into one reduce partition. A task = one
partition on one core, so that partition can't be parallelized (pre-AQE), and its
executor/node also carries the disk/memory load. The fix splits the key (AQE skew
join or salting), not more executors.

**15. Why can a join generate huge local disk usage, and does lowering
`shuffle.partitions` reduce shuffle data?** SMJ writes both sides' shuffle files
(`shuffle_*`) to local disk and may spill during sort — easily exceeding input
size. Lowering `shuffle.partitions` does **not** reduce total shuffle bytes; it
packs the same bytes into fewer, larger partitions (more spill risk). To reduce
bytes, reduce data (filter/project/broadcast) or avoid the shuffle (bucketing).

---

## Production debugging scenarios

**Scenario 1 — One node hits 90% disk and goes YARN-unhealthy mid-job.**
Check the node's `blockmgr-*`. Mostly `shuffle_*` → a large join/groupBy shuffle
is in flight. Confirm in the Stages tab (high Shuffle Write) and check Max/Median
task metrics: if skewed, one hot partition is landing there. Fixes: shrink the
shuffle (filter/project/broadcast the small side), ensure AQE skew split is
actually triggering, and spread bytes with an appropriate partition count. If
instead the dir is mostly `rdd_*`, it's a forgotten `persist` — `unpersist` or drop
to a lighter storage level.

**Scenario 2 — A join that used to be fast is now slow after data growth.**
The previously broadcastable dimension crossed the threshold, so Catalyst switched
from BHJ to SMJ (now shuffling the large side). Confirm the strategy in the SQL
tab (final plan). Options: raise `autoBroadcastJoinThreshold` if the dimension
still fits memory, add a `broadcast()` hint, or accept SMJ and optimize the
shuffle. Refresh table stats so estimates are accurate.

**Scenario 3 — `explain()` shows SortMergeJoin but the UI shows BroadcastHashJoin.**
That's AQE converting SMJ→BHJ at runtime because the shuffle revealed a side is
actually small. Not a bug — `explain()` is the initial plan; the
`AdaptiveSparkPlan` final plan in the UI is what ran. Trust the UI.

**Scenario 4 — Stage is 99% done for 25 minutes on the last task.**
Classic skew straggler. Reduce stage: one task with 50× the median Shuffle Read.
If AQE skew join is on but not splitting, the partition may be under the
threshold/factor or it's an aggregation, not a join — tune
`skewedPartitionThresholdInBytes`/`skewedPartitionFactor`, or salt the hot key.
Adding executors won't help a single task.

**Scenario 5 — OOM right after adding a `broadcast()` hint.**
The "small" side isn't small once deserialized (or after a filter that didn't
reduce it as expected). It's now in the driver and every executor heap. Remove the
forced hint and let AQE decide from runtime size, or verify the side's real size
in the Storage/SQL metrics before forcing a broadcast.

---

## Exercises

1. Write `orders.join(customers, "customer_id")` two ways — default and with a
   `broadcast(customers)` hint — and compare the physical plans (`Exchange` count)
   and the Spark UI Shuffle Write.
2. Take a selective filter and run it before vs. after a join. Compare Shuffle Read
   bytes and stage times; quantify the difference.
3. Create a skewed key (one value = 90% of rows). Observe the straggler task in the
   UI, then toggle `spark.sql.adaptive.skewJoin.enabled` and compare.
4. Set `spark.sql.shuffle.partitions` to 50, 200, and 1000 for the same join.
   Confirm total Shuffle Write is ~constant while per-task size and spill change.
5. On a node, list `blockmgr-*` and classify files as `shuffle_*`, `rdd_*`, or
   `temp_*`; cross-check with the Storage tab and Spill columns.

## Thought experiments

1. If executors had unlimited memory, which join strategies would change, and would
   shuffle disappear? (Consider why co-partitioning is still needed.)
2. You must join two 1 TB tables that are *both* skewed on the *same* key. How do
   AQE skew split and salting interact, and what's your plan?
3. Your dimension table oscillates around the broadcast threshold day to day.
   Design a strategy that's robust to that variance without manual hints.
4. Bucketing both tables on the join key removes the shuffle — but what new costs
   and constraints does bucketing introduce, and when is it worth it on Iceberg?

## Source references

Pinned to **Apache Spark 3.5.x** (mechanisms stable across 3.x):

- `sql/core/.../execution/exchange/ShuffleExchangeExec.scala`,
  `BroadcastExchangeExec.scala` — the `Exchange` operators.
- `sql/core/.../execution/joins/{BroadcastHashJoinExec,SortMergeJoinExec,ShuffledHashJoinExec,BroadcastNestedLoopJoinExec}.scala` —
  the four join operators; `HashedRelation.scala` — the broadcast hash relation.
- `sql/core/.../execution/adaptive/` — AQE: `AdaptiveSparkPlanExec`,
  `OptimizeSkewedJoin`, `CoalesceShufflePartitions`,
  `DynamicJoinSelection`.
- `sql/catalyst/.../optimizer/JoinSelection` and
  `sql/core/.../execution/SparkStrategies.scala` — physical join selection.

## Key takeaways

- A join shuffles because matching keys must be co-located, and inputs aren't
  partitioned by key; the `Exchange` does the hash-partitioning.
- Broadcast Hash Join avoids the big shuffle by copying a small side everywhere;
  Sort Merge Join shuffles+sorts both large sides and scales via disk, not memory.
- `shuffle.partitions` controls bucket count, not shuffle bytes — reduce *data* to
  reduce bytes.
- Catalyst picks the strategy from estimates; AQE fixes those choices at runtime
  (SMJ→BHJ, coalescing, skew split), so read the *final* plan in the UI.
- Skew is a single-task/single-node problem; split the key, don't add executors.
- Attribute local-disk pressure (shuffle vs. cache vs. spill vs. checkpoint) before
  choosing a fix.

## See also

- [Lesson 6 — EXPLAIN and physical plan reading](06-explain-and-physical-plan-reading.md)
  — how to read the operators this lesson produces in `explain()` output.
- [Lesson 5 — Partitions, memory, dynamic allocation, and production debugging](05-partitions-memory-dynamic-allocation-and-production-debugging.md)
  — the production resource and diagnosis framework that builds on this lesson.
- [Lesson 3 — Spark SQL execution and Catalyst](03-spark-sql-execution-and-catalyst.md)
  — plans, `Exchange`, stages, and tasks: the foundation this lesson builds on.
- [Lesson 2 — RDD execution engine internals](02-rdd-execution-engine-internals.md)
  — stages, tasks, and the shuffle boundary in the RDD engine.
- [Lesson 1 — Evolution of Spark APIs](01-evolution-of-spark-apis.md) — Catalyst,
  physical plans, and Tungsten.
- [Module 1 — DAG scheduler](../module-01-spark-architecture/08-dag-scheduler.md).
- [Interview Companion — Spark joins and shuffle](../../02-interview-companion/module-02-apis-and-execution-internals/04-spark-joins-and-shuffle-deep-dive.md)
  — the compressed revision view of this chapter.
- [Glossary](../../../90-reference/glossary.md).

## Terms introduced

- [Broadcast nested loop join](../../../90-reference/glossary.md#broadcast-nested-loop-join)
- [Exchange](../../../90-reference/glossary.md#exchange)
- [External shuffle service](../../../90-reference/glossary.md#external-shuffle-service)
- [Salting](../../../90-reference/glossary.md#salting)
- [Shuffled hash join](../../../90-reference/glossary.md#shuffled-hash-join)
- [Sort merge join](../../../90-reference/glossary.md#sort-merge-join)
- [Spill](../../../90-reference/glossary.md#spill)
