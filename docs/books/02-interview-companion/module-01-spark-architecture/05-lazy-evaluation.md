---
title: "Companion 5 — Lazy evaluation"
description: Interview-companion recall for how and why Spark defers computation.
status: draft
audience: advanced
tags: [module-1, interview, companion, lazy-evaluation]
owner: "@spark-handbook/maintainers"
created: 2026-07-22
updated: 2026-07-22
---

# Companion 5 — Lazy evaluation

**Canonical source:** [Mastery M1 L5 — Lazy evaluation](../../01-engineering-mastery/module-01-spark-architecture/05-lazy-evaluation.md).

## Definition

Spark defers computation:
[transformations](../../../90-reference/glossary.md#transformation) only build a
logical plan; execution starts when an
[action](../../../90-reference/glossary.md#action) is called.

## Why it exists

Deferring lets Catalyst see the whole plan and optimize it (pruning, pushdown,
fusion) before any work runs.

## Must remember

- Transformations are lazy (build the plan); actions are eager (run it).
- Common actions: `count`, `collect`, `show`, `write`, `take`.
- One action ⇒ one job.

## Interview traps

- "`select`/`filter` run immediately." No — nothing runs until an action.
- "Lazy = slow." Lazy enables optimization; it is a performance feature.
- "`show()` runs the whole dataset." It runs only enough to produce the requested
  rows.

## Frequently asked questions

- **Q: Why is Spark lazy?**
  **A:** To optimize the full DAG (predicate pushdown, column pruning, stage
  fusion) instead of one operation at a time.
- **Q: How do you force execution?**
  **A:** Call an action, or `df.count()` when benchmarking.

## Spark UI clues

- No job appears in the **Jobs** tab until an action fires — a quick way to prove
  laziness live.

## Performance notes

- Because planning waits for an action, re-using a DataFrame recomputes it unless
  you `cache()`/`persist()`.

## Staff engineer notes

- Laziness is what makes Catalyst possible: the optimizer needs the complete plan,
  which eager evaluation would never assemble.

## 30-second revision

- Transformations build the plan; actions trigger it.
- Laziness exists so Catalyst can optimize the whole DAG.

## Memory hooks

- **Build, then run** — transformations build, actions run.
