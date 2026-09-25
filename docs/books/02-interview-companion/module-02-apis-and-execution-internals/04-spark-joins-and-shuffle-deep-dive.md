---
title: "Companion 4 — Spark joins and shuffle deep dive"
description: Interview-companion recall for Spark joins and shuffle — why joins shuffle, BHJ vs SMJ, join selection, AQE, skew, optimization, and disk attribution.
status: draft
audience: advanced
tags: [module-2, interview, companion, joins, shuffle, exchange, aqe, skew]
owner: "@spark-handbook/maintainers"
created: 2026-08-10
updated: 2026-08-10
---

# Companion 4 — Spark joins and shuffle deep dive

**Canonical source:** [Mastery M2 L4 — Spark joins and shuffle deep dive](../../01-engineering-mastery/module-02-apis-and-execution-internals/04-spark-joins-and-shuffle-deep-dive.md).
The highest-yield performance topic in senior data/distributed-systems interviews.

## Definition

A distributed join co-locates matching keys from two datasets. Because inputs are
partitioned by file (not key), Spark inserts an
[Exchange](../../../90-reference/glossary.md#exchange) that hash-partitions both
sides by the join key — a [shuffle](../../../90-reference/glossary.md#shuffle) —
then joins each co-partitioned bucket.

## Why it exists

Rows that must match are scattered across executors; the only general way to make
key K meet is to re-partition both sides by `hash(K)`. Broadcast and
[bucketing](../../../90-reference/glossary.md#bucketing) are the ways to avoid it.

## Must remember

- **Execution chain:** DataFrame → Logical Plan → Catalyst → Physical Plan →
  `Exchange` → Shuffle → Stage → Task → Executor. New stage at every `Exchange`;
  one task per shuffle partition.
- **Four strategies:**
  [BHJ](../../../90-reference/glossary.md#broadcast-join) (small side, no shuffle),
  [SMJ](../../../90-reference/glossary.md#sort-merge-join) (both large,
  shuffle+sort, default), [SHJ](../../../90-reference/glossary.md#shuffled-hash-join)
  (medium, shuffle+hash, no sort),
  [BNLJ](../../../90-reference/glossary.md#broadcast-nested-loop-join)
  (non-equi/tiny).
- **`shuffle.partitions` = bucket count, not bytes.** Lowering it does not reduce
  shuffle data; it makes fewer, bigger partitions (more spill risk).
- **`autoBroadcastJoinThreshold`** default **10 MB**; broadcast side sits in driver
  *and* every executor memory → OOM if not truly small.
- **SMJ scales** by streaming + spilling to disk; it never needs a side in RAM.
- **AQE** re-plans at runtime: SMJ→BHJ, coalesce partitions (advisory 64 MB), split
  skew (>256 MB and >5× median). `explain()` = initial; UI = final.
- **Skew** = one hot key → one huge partition → one task/core → max ≫ median.

## Interview traps

- "Lowering `shuffle.partitions` reduces shuffle data." No — same bytes, fewer
  buckets.
- "Spark could just co-locate matching partitions." Inputs aren't keyed; finding +
  co-locating keys *is* the shuffle.
- "Broadcast is always faster." Only if the small side fits driver + executor
  memory.
- "`explain()` is what runs." With AQE it's the *initial* plan; UI shows final.
- "Slow join → add executors." If it's skew, one hot task can't be parallelized by
  adding nodes.
- "Big `blockmgr-*` means the join is broken." Large shuffle files are normal
  mid-join; check headroom and skew.
- "All local disk is shuffle." Could be cache (`rdd_*`), spill (`temp_*`), or
  checkpoint.
- "SMJ needs a side in memory." No — it sorts (spills) and streams.

## Frequently asked questions

- **Q: Why does a join shuffle?**
  **A:** Matching keys live on different executors; the `Exchange`
  hash-partitions both sides by the key so identical keys co-locate.
- **Q: BHJ vs SMJ?**
  **A:** BHJ copies a small side to every executor (no big shuffle); SMJ shuffles
  and sorts both large sides then merges. BHJ when one side < threshold, else SMJ.
- **Q: Why can broadcasting OOM?**
  **A:** The broadcast side is held in the driver and every executor heap, and JVM
  size ≫ on-disk size.
- **Q: Why is SMJ good for large tables?**
  **A:** It streams and spills to disk, so it doesn't need a side in memory —
  trades memory for disk + sort CPU.
- **Q: How does Spark choose a strategy?**
  **A:** Physical planning from the condition + size estimates (under threshold →
  BHJ, else SMJ); AQE can change it at runtime.
- **Q: How does AQE help joins?**
  **A:** SMJ→BHJ conversion, shuffle-partition coalescing, and skew-partition
  splitting, all from real runtime sizes.
- **Q: How would you optimize a 500 GB × 500 GB join?**
  **A:** Filter/project before the join, confirm no broadcast, keep AQE + healthy
  stats, size shuffle partitions to spread bytes, and handle hot keys with AQE skew
  split or salting; plan for heavy shuffle+spill disk.
- **Q: Why one 30-min task while 199 finish in 2?**
  **A:** Skew — one hot key fills one reduce partition; one task on one core does
  all its work.
- **Q: Does lowering `shuffle.partitions` cut shuffle bytes?**
  **A:** No; it changes partition count only. Reduce *data* to cut bytes.

## Spark UI clues

| Concept | Where in the UI |
| --- | --- |
| Join strategy | SQL tab: `BroadcastHashJoin` / `SortMergeJoin` / `ShuffledHashJoin` node |
| Shuffles | SQL tab `Exchange` nodes; Stages → Shuffle Read/Write bytes |
| Skew | Stages → Tasks: Max ≫ Median Duration / Shuffle Read |
| Spill | Stages → Spill (memory/disk) columns |
| AQE at work | SQL: `AdaptiveSparkPlan` — compare initial vs. final plan |
| Cache (disk cause) | Storage tab (cached RDDs/tables + size) |

## Performance notes

- Filter and project **before** the join; `filter → join` ≫ `join → filter` when
  selective (often 10×).
- Broadcast genuine dimensions; bucket/lay out data to skip recurring shuffles.
- Reduce *data* to reduce shuffle bytes; partition count only reshapes tasks.
- Keep [AQE](../../../90-reference/glossary.md#adaptive-query-execution-aqe)
  (coalescing + skew) on; keep table stats/Iceberg metadata healthy so estimates
  are good.
- Avoid redundant `repartition` before a join — the join adds its own `Exchange`.

## Production notes

- A node at 90% local disk → attribute first: `shuffle_*` = shuffle,
  [`rdd_*`](../../../90-reference/glossary.md#storage-level) = cache,
  [`temp_*`](../../../90-reference/glossary.md#spill) = spill, checkpoint dir =
  checkpoint. Each has a different fix.
- A ~55 GB `blockmgr-*` that's ~48 GB `shuffle_*` = a big join/groupBy in flight —
  normal, but risky on a shared node; shrink the shuffle and check skew.
- The [external shuffle service](../../../90-reference/glossary.md#external-shuffle-service)
  keeps shuffle files alive across executor removal (dynamic allocation) — they sit
  on node-local disk until the job/shuffle ends.
- Don't disable AQE for a "predictable plan"; read the final plan in the UI.

## Staff engineer notes

- Always answer joins through the execution chain and name the operator:
  "SMJ inserts an `Exchange hashpartitioning(key, 200)` on each side → stage
  boundary → one reduce task per partition."
- Separate *bytes shuffled* (data property) from *partition count* (config) — it
  signals you understand shuffle cost.
- Skew is a single-partition/single-core problem; the fix splits the key (AQE or
  salting), never "more executors."
- Estimate-driven planning + AQE runtime correction explains most "why did the plan
  change?" questions.

## 30-second revision

- Join shuffles because inputs aren't keyed; `Exchange` hash-partitions both sides.
- BHJ (small, no shuffle) vs SMJ (both large, shuffle+sort, default); SHJ/BNLJ are
  the rest.
- `shuffle.partitions` = buckets, not bytes; cut data to cut bytes.
- AQE: SMJ→BHJ, coalesce, skew-split — final plan in UI, not `explain()`.
- Skew = one hot key → one huge task; split the key.
- Disk: `shuffle_*`/`rdd_*`/`temp_*`/checkpoint — attribute before fixing.

## ASCII diagram

```text
  Sort Merge Join (both large)            Broadcast Hash Join (one small)
  A ─ Exchange hash(key) ─ sort ┐         small ─ broadcast ─▶ every executor
                                ├─ merge  large ─ (NO shuffle) ─ probe hash relation
  B ─ Exchange hash(key) ─ sort ┘         └─ local join, only small side moves ─┘

  Skew:  key A → 15 GB in ONE reduce partition → one 30-min task (straggler)
         AQE skew split → 5 parallel sub-tasks
```

## Memory hooks

- **"Join = co-locate keys"** — that's why it shuffles.
- **"Broadcast the small, shuffle the large only if you must."**
- **"Buckets, not bytes"** — `shuffle.partitions` reshapes, never shrinks.
- **"Plan estimates, AQE knows"** — initial vs. final plan.
- **"Max ≫ median = skew"; split the key, don't add nodes.**
- **"shuffle_ / rdd_ / temp_ / checkpoint"** — the four disk causes.
