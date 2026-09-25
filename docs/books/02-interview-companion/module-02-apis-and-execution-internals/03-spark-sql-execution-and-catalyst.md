---
title: "Companion 3 — Spark SQL execution and Catalyst"
description: Interview-companion recall for how Spark turns DataFrame code into distributed work — plans, Catalyst, Exchange, stages, tasks, codegen, Tungsten, and UnsafeRow.
status: draft
audience: advanced
tags: [module-2, interview, companion, catalyst, plans, exchange, codegen, tungsten, unsaferow]
owner: "@spark-handbook/maintainers"
created: 2026-08-10
updated: 2026-08-10
---

# Companion 3 — Spark SQL execution and Catalyst

**Canonical source:** [Mastery M2 L3 — Spark SQL execution and Catalyst](../../01-engineering-mastery/module-02-apis-and-execution-internals/03-spark-sql-execution-and-catalyst.md).
The execution foundation every other Spark answer builds on.

## Definition

Spark SQL execution is the translation of declarative DataFrame/SQL code into
distributed work: a [logical plan](../../../90-reference/glossary.md#logical-plan)
is resolved by the [analyzer](../../../90-reference/glossary.md#analyzer),
rewritten by [Catalyst](../../../90-reference/glossary.md#catalyst), turned into a
[physical plan](../../../90-reference/glossary.md#physical-plan), cut into
[stages](../../../90-reference/glossary.md#stage) at
[`Exchange`](../../../90-reference/glossary.md#exchange) boundaries, and run as
[tasks](../../../90-reference/glossary.md#task) on
[executors](../../../90-reference/glossary.md#executor).

## Why it exists

Declarative code plus deferred execution lets Spark see the whole query and
optimize it (pushdown, pruning, operator fusion) before running anything — which
would be impossible if each transformation executed eagerly.

## Must remember

- **The chain:** DataFrame API → Logical Plan → Analysis → Catalyst → Physical Plan
  → Stages → Tasks → Executors → execution.
- Transformations are lazy; **one action = one job**.
- **Analyzer** binds tables/columns/functions/types (`AnalysisException` lives
  here). **Catalyst** rewrites plans. **Physical planning** picks operators.
  *None* touch data.
- Top optimizations: **predicate pushdown**, **column pruning**, constant folding,
  filter combining.
- Physical operators declare **distribution/ordering requirements**; unmet →
  planner inserts **`Exchange`** → shuffle → **stage boundary**.
- **Stages = shuffles + 1** (linear plan). **One task = one partition.**
  Concurrency = executors × cores.
- Aggregation is **two-phase**: partial (pre-shuffle) then final (post-shuffle).
- Driver plans and schedules; it **never holds the dataset** (except what an action
  returns — `collect()` is the trap).
- **Tungsten** = umbrella: **UnsafeRow** (compact binary row *representation*) +
  **whole-stage codegen** (generated JVM execution *logic*) + memory management.
- Disk: **`shuffle_*`** = shuffle, **`rdd_*`** = cache/persist/localCheckpoint,
  **`temp_*`** = spill. Only `rdd_*` shows in the Storage tab.

## Interview traps

- "Transformations run as written." No — they build a plan; actions execute.
- "Catalyst processes data." It rewrites plan trees on the driver only.
- "Codegen creates Java objects that Tungsten replaces with UnsafeRow."
  **Wrong** — no conversion step. UnsafeRow is the row format; codegen is the
  generated logic; the generated code reads/writes UnsafeRows directly.
- "Tungsten is one component." It's an initiative (binary rows, memory management,
  cache-aware structures, codegen).
- "Every `blockmgr-*` file is cache." `shuffle_*` / `rdd_*` / `temp_*` differ.
- "Shuffle files show in the Storage tab." They never do.
- "The driver processes the dataset." Only `collect()`-style actions pull data.
- "More partitions = more parallelism." Capped by total cores; extra = more waves.
- "`localCheckpoint` is a cheap reliable checkpoint." Local `rdd_*` + truncated
  lineage = unrecoverable if the executor dies.
- "`explain()` is what runs." With AQE it's the *initial* plan; the UI shows final.

## Frequently asked questions

- **Q: What is lazy evaluation and why?**
  **A:** Transformations build a plan; actions execute. It lets Catalyst optimize
  the whole query (pushdown, pruning, fusion).
- **Q: Logical vs. physical plan?**
  **A:** Logical = *what* the query means (no partitioning). Physical = *how* it
  runs — concrete, partitioning-aware operators producing `RDD[InternalRow]`.
- **Q: Catalyst optimization vs. physical planning?**
  **A:** Optimization rewrites what's computed into an equivalent cheaper form;
  physical planning picks the algorithm and inserts exchanges. Optimization first,
  because implementation choice depends on surviving data volume.
- **Q: What is `Exchange` and why does it shuffle?**
  **A:** The operator that redistributes data when required partitioning isn't
  satisfied. Map tasks hash rows into local shuffle files; reduce tasks fetch their
  bucket from every map task.
- **Q: Stages, tasks, partitions?**
  **A:** Stages cut at shuffles; one task per partition; concurrency = executors ×
  cores. 200 partitions on 40 slots ≈ 5 waves.
- **Q: Does the driver process the dataset?**
  **A:** No — it plans, schedules, and receives only what the action returns.
- **Q: What is whole-stage codegen?**
  **A:** Fusing a stage's operators into one generated, compiled Java method — a
  tight loop instead of per-operator virtual calls. `*(n)` in plans marks groups.
- **Q: What is UnsafeRow?**
  **A:** Spark's compact binary row (contiguous memory, offset access) implementing
  `InternalRow` — less memory, less GC, near-zero serialization for shuffle.
- **Q: Why can a simple `groupBy` fill local disk?**
  **A:** Its final aggregate needs clustering by the key → `Exchange` → map tasks
  write `shuffle_*` to local disk, plus `temp_*` spill if buffers overflow.
- **Q: What happens if an executor fails mid-stage?**
  **A:** Tasks are rescheduled and retried (deterministic per partition); lost
  shuffle output triggers `FetchFailedException` and resubmission of missing map
  tasks unless the external shuffle service serves it; cached blocks recompute from
  lineage — except `localCheckpoint`, which can't.

## Spark UI clues

| Concept | Where in the UI |
| --- | --- |
| Plan and operators | SQL tab (`Exchange`, `PushedFilters`, `*(n)` codegen, `AdaptiveSparkPlan`) |
| Stage boundaries | Count `Exchange` nodes; Jobs → stage list |
| Expensive stage | Stages tab, sort by duration |
| Skew | Stages → Max vs. Median task duration / shuffle read |
| Shuffle volume | Stages → Shuffle Read / Shuffle Write |
| Spill | Stages → Spill (memory/disk) columns |
| Cache (and its size) | **Storage tab** — the definitive cache-vs-shuffle answer |
| Bad nodes / GC / loss | Executors tab |

## Performance notes

- Confirm **pushdown and pruning** actually happened (`PushedFilters`, short column
  list) — a Python UDF silently disables pushdown.
- Prefer built-in expressions over Python UDFs: they keep **codegen fusion** and
  avoid per-row JVM↔Python serialization.
- Fewer `Exchange` nodes = fewer stages = less disk/network.
- Per-task memory ≈ executor heap ÷ cores — oversized partitions spill.
- Two-phase aggregation already reduces shuffle; don't fight it with manual
  `repartition`.

## Production notes

- Chain to remember: `Physical Plan → Exchange → Shuffle → BlockManager → local
  disk` — separate from `cache/persist/localCheckpoint → rdd_* → BlockManager`.
- On a shared cluster (19 nodes, ~500 GB local disk, ~15 apps), concurrent shuffle
  footprints share one disk budget; a node hitting the limit goes unhealthy, drops
  executors, and causes fetch failures for *other* apps.
- Attribute before acting: Storage tab large → cache; big Shuffle Write → shuffle;
  big Spill → sizing/skew.
- `localCheckpoint()` writes `rdd_*` to executor-local disk **and** truncates
  lineage — losing that executor loses the data permanently.

## Staff engineer notes

- The strongest answers trace requirements: "the final aggregate requires
  clustering by the key, the child didn't provide it, so the planner inserted an
  `Exchange`" — shuffles are *derived*, not arbitrary.
- Keep the three layers distinct: what the query means (logical), how it runs
  (physical), and what it costs (stages/tasks/bytes).
- Be precise on Tungsten: representation (UnsafeRow) and execution (codegen) are
  orthogonal, complementary axes.
- Disk attribution by file prefix is a rare, concrete signal of real production
  experience.

## 30-second revision

- API → logical plan → analyzer → Catalyst → physical plan → stages → tasks →
  executors.
- Lazy until an action; Catalyst optimizes plans, never data.
- Unmet distribution requirement → `Exchange` → shuffle → stage boundary; stages =
  shuffles + 1.
- One task = one partition; concurrency = executors × cores; driver holds no data.
- Tungsten = UnsafeRow (binary rows) + whole-stage codegen (generated logic); they
  work together, no replacement step.
- `shuffle_*` / `rdd_*` / `temp_*` — attribute disk before tuning.

## ASCII diagram

```text
  DataFrame API
     ↓ (lazy)
  Logical Plan ── analyzer ──▶ resolved ── Catalyst ──▶ optimized
     ↓
  Physical Plan   (operators declare distribution requirements)
     ↓ unmet requirement
  Exchange ──────────────── stage boundary ────────────────┐
     ↓                                                      │
  Stage 0: scan→filter→project→partialAgg  *(codegen, UnsafeRow)
     ↓ shuffle_* written to local disk (blockmgr-*)
  Stage 1: shuffle read → finalAgg → write
     ↓
  Output   (driver only coordinates; executors hold the data)
```

## Memory hooks

- **"Plan, optimize, then run"** — nothing touches data until the action.
- **"Requirement unmet → Exchange"** — that's the whole shuffle story.
- **"Shuffles + 1 = stages."**
- **"UnsafeRow is the data, codegen is the code"** — complementary, not sequential.
- **"shuffle_ / rdd_ / temp_"** — shuffle, cache, spill.
