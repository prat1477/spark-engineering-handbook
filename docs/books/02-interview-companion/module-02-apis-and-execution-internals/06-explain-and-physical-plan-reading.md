---
title: "Companion 6 — EXPLAIN and physical plan reading"
description: Interview-ready recall for reading Spark physical plans — FileScan, Exchange, joins, aggregates, AQE — and pairing them with Spark UI evidence.
status: draft
audience: advanced
tags: [module-2, interview, companion, explain, physical-plan, aqe, spark-ui]
owner: "@spark-handbook/maintainers"
created: 2026-09-25
updated: 2026-09-25
---

# Companion 6 — EXPLAIN and physical plan reading

**Canonical source:** [Mastery M2 L6 — EXPLAIN and physical plan reading](../../01-engineering-mastery/module-02-apis-and-execution-internals/06-explain-and-physical-plan-reading.md).

## Definition

Physical-plan reading is the skill of translating `Dataset.explain()` output into
a hypothesis about scans, shuffles, joins, aggregation, and AQE — then confirming
or rejecting that hypothesis with Spark UI metrics.

## Why it exists

Operator names in a plan are faster evidence than guessing configuration. The plan
is intention; the UI is runtime.

## Must remember

- Java: `df.explain()`, `df.explain(true)`, prefer `df.explain("formatted")`.
- Parsed → analyzed → optimized → physical. AQE *final* plan is in the SQL UI.
- `FileScan`/`BatchScan`: `ReadSchema` = column pruning evidence; `PushedFilters`
  = pushdown intent, **not** proof of row-group pruning.
- Partition prune ≠ file skip ≠ Parquet row-group prune.
- `Exchange` ≈ shuffle/redistribution; not automatically a defect.
- SMJ = two Exchanges + two Sorts + merge; BHJ = broadcast + local probe; SHJ =
  shuffle + per-partition hash table.
- Aggregation: partial `HashAggregate` → `Exchange` → final `HashAggregate`.
- `BatchEvalPython` = JVM–Python boundary; UDF is opaque, neighbors can still
  optimize.
- `shuffle.partitions=2000` ≠ 2000 final tasks; `AQEShuffleRead` consumes existing
  output.
- AQE cannot unwrite a completed shuffle.
- Plan + UI + capacity (Lesson 5). Shuffle ≠ spill.

## Interview traps

- "`explain()` is what ran." With AQE, often the initial plan.
- "`PushedFilters` means row groups were skipped." No.
- "`Exchange` is bad." Judge bytes and skew.
- "Smaller table ⇒ broadcast." Post-filter size, unified memory, concurrency.
- "Two Exchanges in SMJ are redundant." Both sides must co-partition.
- "2000 shuffle partitions ⇒ 2000 tasks." AQE coalesce/split.
- "Python UDF disables Catalyst." Only that expression is a black box.
- "More partitions fix a hot key." One key → one partition → one task.
- "2 GB is always safe to broadcast." Not on 12 GB × 4-slot shared executors.

## Frequently asked questions

- **Q: `explain()` vs `explain(true)`?**
  **A:** Simple physical vs. all four plan stages. Use formatted in production.
- **Q: What does `Exchange` mean?**
  **A:** Redistribution, usually a shuffle and stage boundary.
- **Q: Why two Exchanges and two Sorts in SMJ?**
  **A:** Each side is hash-partitioned on the join key, then sorted so partitions
  can merge. No global hash table.
- **Q: When is BHJ worth it?**
  **A:** When the *materialized* build side is small enough for executor memory
  under concurrency — not merely "the other table is smaller."
- **Q: Why can 500 GB become 30 GB shuffle?**
  **A:** Partial aggregation before `Exchange`.
- **Q: Why isn't `shuffle.partitions` the task count?**
  **A:** AQE can coalesce or split how shuffle output is read.
- **Q: Does AQE undo shuffle?**
  **A:** No. It changes eligible downstream decisions.
- **Q: `BatchEvalPython` — now what?**
  **A:** Prefer native Spark functions; Pandas UDF is a partial mitigation.
- **Q: Plan looks like SMJ but the job is fast — broken?**
  **A:** No. Confirm with shuffle bytes and even tasks; SMJ is the large-large
  default.
- **Q: Scan still huge with pushed equality filter?**
  **A:** Inspect partition prune, file skipping, then row groups — separately.

## Spark UI clues

| Plan | UI |
| --- | --- |
| FileScan / BatchScan | Input files, bytes, rows |
| Exchange | Shuffle Write / Read, stage split |
| Sort / HashAggregate | Spill, peak execution memory |
| Joins | Task duration vs. shuffle read distribution |
| BroadcastExchange | Broadcast size, GC/memory |
| BatchEvalPython | CPU, process/overhead memory |
| AdaptiveSparkPlan / AQEShuffleRead | Final plan, actual task count |

## Performance notes

- Filter and project before every `Exchange`.
- Confirm `ReadSchema` is narrow.
- Broadcast only measured post-filter relations.
- Replace Python UDFs that sit on the critical path.
- Do not raise shuffle partitions until scan and shuffle *bytes* are understood.
- Pair SMJ slowness with sort spill and skew, not the merge name.

## Production notes

- Iceberg: `BatchScan` reads like `FileScan`; still verify snapshot files vs.
  files actually read.
- Shared EMR: concurrent broadcasts multiply memory.
- Always compare initial `explain` with SQL-tab final plan when AQE is on.
- Checklist order: scan → shuffle → join/agg/sort → Python → AQE → capacity.

## Staff engineer notes

- State a one-sentence hypothesis from the plan, then name the metric that would
  falsify it.
- Skip granularity (partition / file / row group / residual filter) is how you
  avoid lying with `PushedFilters`.
- SHJ vs SMJ is a planner choice; mis-estimated build partitions are an SHJ-specific
  OOM/spill mode.
- `AQEShuffleRead` is a read spec over existing map output, not a reshuffle.

## 30-second revision

- Four plans; read physical + AQE final.
- Scan: schema, pushed filters, actual bytes.
- Exchange = shuffle; SMJ two-sided; BHJ broadcast if truly small.
- Partial agg shrinks shuffle; sort/agg spill is not shuffle.
- Python = boundary; AQE adapts reads, not history.
- UI confirms the plan.

## ASCII diagram

```text
df.explain("formatted")
        ↓
FileScan/BatchScan  →  ReadSchema, PushedFilters, format
        ↓
Exchange?           →  Shuffle Write/Read, skew
        ↓
Sort / HashAgg      →  spill, peak execution memory
        ↓
SMJ / BHJ / SHJ     →  strategy vs. actual sizes
        ↓
AdaptiveSparkPlan   →  AQEShuffleRead, final task count
        ↓
Spark UI evidence   →  accept or reject the hypothesis
```

## Memory hooks

- **"Hypothesis then evidence"** — plan, then UI.
- **"Pushdown is intent; skipping is IO."**
- **"Two shuffles, two sorts, merge"** — SMJ.
- **"Broadcast the relation, not the table name."**
- **"2000 is initial."**
- **"AQE does not time-travel shuffle files."**
