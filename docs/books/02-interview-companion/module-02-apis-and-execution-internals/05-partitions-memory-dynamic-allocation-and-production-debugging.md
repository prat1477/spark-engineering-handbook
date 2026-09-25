---
title: "Companion 5 — Partitions, memory, dynamic allocation, and production debugging"
description: Interview-ready recall for Spark partitioning, shuffle and spill, executor memory, AQE, dynamic allocation, YARN, and production diagnosis.
status: draft
audience: advanced
tags: [module-2, interview, companion, partitions, memory, aqe, dynamic-allocation, yarn, debugging]
owner: "@spark-handbook/maintainers"
created: 2026-09-07
updated: 2026-09-07
---

# Companion 5 — Partitions, memory, dynamic allocation, and production debugging

**Canonical source:** [Mastery M2 L5 — Partitions, memory, dynamic allocation,
and production debugging](../../01-engineering-mastery/module-02-apis-and-execution-internals/05-partitions-memory-dynamic-allocation-and-production-debugging.md).

## Definition

Production Spark reasoning connects four constraints: how the Physical Plan
partitions and redistributes data, how tasks consume executor memory and slots,
how dynamic allocation requests capacity, and whether YARN can allocate that
capacity from the physical cluster.

## Why it exists

Most incorrect Spark tuning changes a configuration from the wrong layer. This
model makes the bottleneck measurable before a change is made.

## Must remember

- DataFrame → plans → stages → tasks → executors: Catalyst plans; executors run.
- Input partitions ≠ shuffle partitions ≠ Parquet row groups.
- One task normally processes one partition.
- `executor.cores` controls task slots, not fixed per-task memory.
- `spark.sql.shuffle.partitions` controls initial SQL shuffle buckets, not CPU.
- Shuffle = redistribution; spill = temporary execution-memory I/O.
- AQE adapts eligible downstream work; it cannot undo a completed shuffle.
- Join skew ≠ aggregation skew; AQE skew join does not fix generic `groupBy` skew.
- `executor.memory` = JVM heap; overhead = non-heap/container process memory.
- Cache can recompute; local checkpoint may be unrecoverable after executor loss.
- `maxExecutors` is a ceiling, not a reservation.
- Spark requests; YARN decides; the cluster provides.

## Interview traps

- "A 1 GB file gets 200 partitions because shuffle partitions is 200." False:
  scan planning and shuffle planning are independent.
- "One row group equals one Spark task." False: storage and execution structures.
- "Four cores and 16 GB means 4 GB per task." False: managed memory is shared.
- "More partitions create capacity." False: they expose work, not CPU.
- "AQE coalescing rewrites 200 shuffle files into 20." Not necessarily; fewer
  tasks can read groups of existing partitions.
- "AQE fixes all skew." Its skew optimization applies to eligible joins.
- "300 GB spill means 300 GB shuffle." They are independent metrics.
- "Overhead is only Python memory." It covers all non-heap/process memory.
- "Cache prevents scale-down." Dynamic allocation may remove cached executors.
- "`maxExecutors=50` guarantees 50 executors." YARN still controls allocation.

## Frequently asked questions

- **Q: What controls scan partitions?**
  **A:** File sizes/count/layout, `maxPartitionBytes`, `openCostInBytes`, format
  splittability, and source planning.
- **Q: What controls shuffle partitions?**
  **A:** The operator/partitioning expression and initial
  `spark.sql.shuffle.partitions`, then AQE may adapt downstream reads.
- **Q: What is shuffle versus spill?**
  **A:** Shuffle moves data to satisfy partitioning; spill writes temporary state
  because execution memory is insufficient.
- **Q: Why might 500 GB input produce 30 GB shuffle?**
  **A:** Map-side partial aggregation combines repeated keys before Exchange.
- **Q: Why is one task among 200 slow?**
  **A:** First suspect one oversized/skewed partition; compare its bytes, records,
  spill, and peak memory with the median.
- **Q: Why does only 40 of 500 pending tasks run?**
  **A:** Ten 4-core executors offer 40 slots. Prove whether Spark requested more,
  then inspect YARN if it did.
- **Q: Heap is 9/12 GB but YARN kills the container—why?**
  **A:** Total process memory exceeded heap + overhead; inspect Python, Arrow,
  native/direct, and JVM non-heap memory.
- **Q: Does AQE coalescing physically reshuffle?**
  **A:** Not necessarily; one downstream task can read several existing shuffle
  partition ranges.
- **Q: Does cache pin an executor?**
  **A:** No guarantee. Blocks can be lost and recomputed after removal.
- **Q: How do you debug executors not scaling down?**
  **A:** Verify idleness/timeout, then determine whether Spark requested removal
  and whether YARN completed the release.

## Spark UI clues

| Evidence | Interpretation |
| --- | --- |
| Physical Plan `Exchange` | Shuffle/stage boundary |
| Initial vs final adaptive plan | AQE changes |
| One/few extreme task durations | Skew or partition imbalance |
| Shuffle Read/Write | Redistributed bytes |
| Memory/Disk Bytes Spilled | Execution-memory pressure |
| Peak Execution Memory | Per-task buffered-state pressure |
| Storage tab | Cache/persist, not shuffle |
| Executor timeline/count | Scale-up/down and churn |
| Failed tasks/fetch failures | Executor/node/shuffle availability |

## Performance notes

- Reduce/filter/project before Exchange to shrink shuffled bytes.
- Tune partition count from actual post-shuffle bytes and task distributions.
- More cores per executor increase concurrent contenders for the same heap.
- `SUM`/`COUNT` keep compact state; `collect_list`/`collect_set` can grow heavily.
- Add executors only when enough partitions exist and YARN can allocate them.
- Use salting only for confirmed, material aggregation hot keys.

## Production notes

- On shared EMR, shuffle, spill, cache, and other applications compete for local
  disk; classify each before acting.
- A YARN physical-memory kill with spare heap points to container overhead.
- `localCheckpoint` plus dynamic executor churn can produce unrecoverable
  `Checkpoint block not found`.
- Capture Spark requested/registered executor counts alongside YARN pending
  containers to separate demand from allocation.

## Staff engineer notes

- Treat resource allocation as multidimensional: CPU can be free while memory,
  queue policy, node fit, or node health blocks an executor.
- State what evidence would falsify your first diagnosis.
- Compare task distributions, not only stage totals.
- Partition count is useful parallelism only when both work and slots exist.
- Scaling can worsen network, S3, disk, GC, or scheduling bottlenecks.

## 30-second revision

- Input/file partitions, shuffle partitions, and Parquet row groups differ.
- One partition → one task attempt; cores → concurrent slots; memory is shared.
- Shuffle moves data; spill handles memory pressure.
- AQE changes downstream decisions, not completed work.
- Join-skew automation does not fix group-by skew.
- Heap and container overhead have different failure signatures.
- Dynamic allocation requests; YARN may refuse; `maxExecutors` guarantees nothing.
- Diagnose query → stage → tasks → shuffle/spill → executors → YARN.

## ASCII diagram

```text
Data/plan shape
  Input partitions → tasks → [Exchange] → shuffle partitions → AQE reads
                           ↓
Executor resources
  cores → task slots       heap → shared execution/storage memory → spill
                           overhead → Python/native/direct/non-heap
                           ↓
Capacity
  pending tasks → dynamic allocation request → YARN decision → cluster nodes

Spark requests. YARN decides. The cluster provides.
```

## Memory hooks

- **"Storage, execution, allocation"** — row groups; partitions/tasks; YARN.
- **"Move versus overflow"** — shuffle moves; spill handles overflow.
- **"Work plus slots"** — partitions alone are not parallel execution.
- **"Request is not reservation"** — `maxExecutors` is only a ceiling.
- **"One straggler, inspect distribution"** — do not add a cluster for one key.
- **"Diagnose first, tune second."**
