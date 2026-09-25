---
title: "Companion 12 — Partitions"
description: Interview-companion recall for how partitions drive parallelism.
status: draft
audience: advanced
tags: [module-1, interview, companion, partitions, parallelism]
owner: "@spark-handbook/maintainers"
created: 2026-07-22
updated: 2026-07-22
---

# Companion 12 — Partitions

**Canonical source:** [Mastery M1 L12 — Partitions](../../01-engineering-mastery/module-01-spark-architecture/12-partitions.md).

## Definition

A [partition](../../../90-reference/glossary.md#partition) is a slice of a
dataset; it is the unit of parallelism, because one
[task](../../../90-reference/glossary.md#task) processes one partition.

## Why it exists

Distributed work must be chopped into independent pieces; partitions are those
pieces, and their count sets how much runs in parallel.

## Must remember

- **Partition count → task count → parallelism.**
- `spark.range()` uses `SparkContext.defaultParallelism` unless configured.
- **Storage partitions** (on disk/layout) ≠ **execution partitions** (at runtime).

## Interview traps

- "More partitions is always better." Too many creates scheduling overhead and
  tiny tasks; too few underuses the cluster.
- "On-disk partitioning and shuffle partitions are the same." They are not — disk
  layout vs. runtime `spark.sql.shuffle.partitions`.
- "`repartition` and `coalesce` are the same." `repartition` shuffles (can
  increase); `coalesce` avoids a full shuffle (only decreases well).

## Frequently asked questions

- **Q: How many partitions should a stage have?**
  **A:** Enough that each task handles roughly a hundred-ish MB and all cores stay
  busy; tune `spark.sql.shuffle.partitions` (default 200) with AQE on.
- **Q: `repartition` vs. `coalesce`?**
  **A:** `repartition(n)` full-shuffles to exactly `n`; `coalesce(n)` merges
  without a full shuffle to reduce partitions cheaply.

## Spark UI clues

- Stage **task count** = input partition count; wildly uneven task input sizes
  indicate partition skew.

## Performance notes

- Right-size partitions to data volume and core count; enable AQE to coalesce
  small post-shuffle partitions automatically.

## Production notes

- The "small files problem": too many output partitions writes many tiny files;
  `coalesce`/compaction before write fixes it.

## Staff engineer notes

- Partitioning is the lever behind almost every performance issue — parallelism,
  shuffle size, skew, and file counts all trace back to partition count and
  distribution.

## 30-second revision

- Partition count drives task count drives parallelism.
- Storage ≠ execution partitions; `repartition` shuffles, `coalesce` doesn't.

## Memory hooks

- **One partition, one task** — and partitions are the master performance dial.
