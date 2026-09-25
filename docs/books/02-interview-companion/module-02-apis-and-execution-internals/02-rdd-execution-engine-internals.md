---
title: "Companion 2 — RDD execution engine internals"
description: Interview-companion recall for how Spark executes a query after Catalyst — RDDs, dependencies, lineage, compute(), iterators, locality, and stages.
status: draft
audience: advanced
tags: [module-2, interview, companion, rdd, execution, stages, shuffle, locality]
owner: "@spark-handbook/maintainers"
created: 2026-07-31
updated: 2026-07-31
---

# Companion 2 — RDD execution engine internals

**Canonical source:** [Mastery M2 L2 — RDD execution engine internals](../../01-engineering-mastery/module-02-apis-and-execution-internals/02-rdd-execution-engine-internals.md).
This is the "how Spark actually runs" topic — the layer below the DataFrame API
where staff-level interviews live.

## Definition

The [RDD](../../../90-reference/glossary.md#rdd) execution engine is the runtime
that turns Catalyst's [physical plan](../../../90-reference/glossary.md#physical-plan)
into work: an `RDD[InternalRow]` is scheduled into
[stages](../../../90-reference/glossary.md#stage) and
[tasks](../../../90-reference/glossary.md#task) that pull rows through
iterator pipelines on executors.

## Why it exists

The RDD is Spark's execution abstraction (not just the old API). It stores *how to
compute* data — enabling [lazy evaluation](../../../90-reference/glossary.md#lazy-evaluation),
fault tolerance by recomputation, and memory-efficient pipelining — into which
every DataFrame compiles.

## Must remember

- **An RDD = 5 properties:** partitions, dependencies, `compute()`, (partitioner),
  (preferred locations) + a storage level. **Metadata, not data.**
- **One partition = one task.** Storage partitions (on disk) ≠ execution
  partitions (at runtime).
- **Narrow** dep = computable from one parent partition → pipelines in a stage.
  **Wide** dep = needs many parent partitions → [shuffle](../../../90-reference/glossary.md#shuffle)
  → stage boundary.
- **#stages = #shuffles + 1** (linear plan).
  [ShuffleMapStage](../../../90-reference/glossary.md#shufflemapstage) writes shuffle
  output; [ResultStage](../../../90-reference/glossary.md#resultstage) computes the
  action.
- **Lineage → fault tolerance:** recompute lost partitions from parents.
- **Tasks call `iterator`, not `compute`:** `iterator` checks cache → checkpoint →
  else `compute`, which recurses to parents.

## Interview traps

- "RDDs are legacy/unused." The user API is legacy; the RDD is the live engine
  under every DataFrame.
- "An RDD holds data." Only if cached — otherwise it's a recompute recipe.
- "Every transformation is a stage." Only **wide** ones create boundaries.
- "`join` always shuffles." Broadcast and bucketed joins don't.
- "`cache` makes a job fault-tolerant." Cache is a speed shortcut over lineage
  that's still there; a lost cached block is recomputed.
- "`localCheckpoint` is a faster checkpoint." It cuts lineage **and** keeps the
  only copy on an executor — losing that executor fails the job.
- "`compute` returns a list." It returns an **iterator**; nothing materializes
  wholesale except at sort/agg/shuffle/cache/`collect`.

## Frequently asked questions

- **Q: What does an RDD actually store, and why not the data?**
  **A:** The five properties above. Metadata-not-data is what enables laziness,
  fault tolerance without replication, and iterator pipelining.
- **Q: Which ops cause a shuffle and why?**
  **A:** Wide deps — `groupBy`, `distinct`, non-broadcast `join`, `repartition`,
  `orderBy`, key aggregations — because a child partition needs rows from many
  parents, so data redistributes by key across the network.
- **Q: How many stages for `read → filter → groupBy → orderBy → write`?**
  **A:** Three. Two wide ops → two shuffles → #shuffles + 1.
- **Q: How does Spark achieve fault tolerance without replication?**
  **A:** Lineage — recompute lost partitions from parents; lost shuffle output
  re-runs the parent ShuffleMapStage's missing map tasks.
- **Q: cache vs. checkpoint vs. localCheckpoint?**
  **A:** cache = reuse, keeps lineage; checkpoint = durable, cuts lineage;
  localCheckpoint = cuts lineage but local-only, so it forfeits fault tolerance.
- **Q: Why an iterator, and where does Spark materialize?**
  **A:** Iterators stream rows (O(1) memory for narrow chains); materialization
  happens only at sorts, aggregations, shuffle, cache, and `collect`.
- **Q: What are the data locality levels?**
  **A:** PROCESS_LOCAL → NODE_LOCAL → RACK_LOCAL → ANY, with `spark.locality.wait`
  (3s) before each fallback.

## Spark UI clues

| Concept | Where in the UI |
| --- | --- |
| Stages & boundaries | Jobs → DAG Visualization: boxes = stages, arrows = shuffles |
| Shuffles | SQL tab `Exchange` nodes; Stages → shuffle read/write bytes |
| Skew | Stages → a task's duration/shuffle-read ≫ median |
| Spill | Stages → spill (memory/disk) columns (a materialization point) |
| Locality | Stages → Tasks table → "Locality Level" column |
| Cache | Storage tab → cached blocks and their executors |
| Executor loss | `FetchFailedException` in logs + executor timeline gaps |

## Performance notes

- Count `Exchange` nodes in `explain("formatted")`; removing one shuffle usually
  beats resizing the cluster.
- Prefer `reduceByKey`/built-in aggregations over `groupByKey` (map-side
  pre-aggregation shuffles less).
- Keep [AQE](../../../90-reference/glossary.md#adaptive-query-execution-aqe) on: it
  coalesces small shuffle partitions (advisory 64 MiB) and splits skew.
- Size input partitions ~128 MiB (`spark.sql.files.maxPartitionBytes`); fix small
  files at the writer.
- Cache reused datasets — also upgrades locality to PROCESS_LOCAL.

## Production notes

- On spot/preemptible clusters use **reliable** `checkpoint()` for long iterative
  jobs; never `localCheckpoint()` as a "cheap checkpoint."
- Repeated `FetchFailedException` = executors holding shuffle output are dying
  (spot churn, OOM). Stabilize executors / enable external shuffle service before
  tuning the query.
- Small-file explosions come from the writer (streaming micro-batches, high-card
  `partitionBy`) — compact with `OPTIMIZE`/`coalesce`.

## Staff engineer notes

- Frame execution as: physical plan → `RDD[InternalRow]` → DAG scheduler walks
  dependencies backward, cutting stages at shuffle deps → tasks pull iterators.
- The narrow/wide bit explains stages, shuffles, skew, and most cost — always
  return to it.
- Name the mechanism, not the symptom: "wide dependency → DAG scheduler ends a
  ShuffleMapStage → exchange writes/fetches" beats "it shuffles."
- `localCheckpoint` losing fault tolerance (cuts lineage + local-only copy) is the
  detail that separates real understanding from memorization.

## 30-second revision

- RDD = 5 properties (partitions, dependencies, `compute`, partitioner, preferred
  locations) plus a storage level. Metadata, not data.
- Narrow = pipeline in a stage; wide = shuffle = stage boundary; #stages =
  #shuffles + 1.
- Lineage → recompute lost partitions. cache keeps lineage; checkpoint cuts it
  durably; localCheckpoint cuts it *and* risks the data.
- Tasks call `iterator` (cache → checkpoint → compute); rows stream via nested
  iterators; materialize only at sort/agg/shuffle/cache/`collect`.
- Locality: PROCESS_LOCAL → NODE_LOCAL → RACK_LOCAL → ANY; wait 3s per level.

## ASCII diagram

```text
  Physical Plan → RDD[InternalRow]
        │  DAGScheduler walks deps BACKWARD, cuts at shuffle deps
        ▼
  ┌──────────────┐  shuffle  ┌──────────────┐
  │ ShuffleMap   │──────────▶│ ResultStage  │     boxes = stages
  │ Stage 0      │  (barrier)│ (action)     │     arrow = shuffle
  │ scan→filter  │           │ agg→write    │     #arrows + 1 = #stages
  └──────────────┘           └──────────────┘
   one task per partition; each task PULLS rows through nested iterators:
     top.next() → map.next() → filter.next() → scan.next()  (one row at a time)
```

## Memory hooks

- **"5 props, no data"** — partitions, deps, compute, partitioner, locations.
- **"Narrow no move, wide must move."**
- **"Shuffles + 1 = stages."**
- **"Lineage rebuilds; cache reuses; checkpoint durably cuts; localCheckpoint
  gambles."**
- **"iterator before compute"** — cache/checkpoint are checked first.
