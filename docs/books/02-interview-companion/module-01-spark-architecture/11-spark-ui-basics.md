---
title: "Companion 11 — Spark UI basics"
description: Interview-companion recall for the key Spark UI tabs and what they tell you.
status: draft
audience: advanced
tags: [module-1, interview, companion, spark-ui, observability]
owner: "@spark-handbook/maintainers"
created: 2026-07-22
updated: 2026-07-22
---

# Companion 11 — Spark UI basics

**Canonical source:** [Mastery M1 L11 — Spark UI basics](../../01-engineering-mastery/module-01-spark-architecture/11-spark-ui-basics.md).

## Definition

The Spark UI is the built-in web interface for observing execution across jobs,
stages, tasks, executors, and cached data.

## Why it exists

You cannot tune what you cannot see; the UI is where plans, skew, spills, and
failures become visible.

## Must remember

- Key tabs: **Jobs, Stages, SQL, Executors, Storage**.
- **One partition = one task.**
- SQL tab → the plan; Stages tab → task-level detail; Executors tab → resource use.

## Interview traps

- "The UI shows the logical plan only." The **SQL** tab shows the *physical* plan
  with metrics (rows, spill, shuffle bytes).
- "Green means healthy." A completed stage can still hide skew and spill — read
  the task distribution, not just the status.

## Frequently asked questions

- **Q: A job is slow — where do you look first?**
  **A:** SQL tab for the plan, then Stages for the slow stage's task time
  distribution (skew) and shuffle read/write and spill.
- **Q: How do you spot skew in the UI?**
  **A:** In the slow stage, a max task duration far above the median.

## Spark UI clues

| Symptom | Where to look |
| --- | --- |
| Skew | Stages → task duration max ≫ median |
| Spill | Stages → "Spill (memory/disk)" columns |
| Too many tasks | Stages → task count vs. cores |
| Lost executors | Executors → failed/removed |

## Performance notes

- Watch shuffle read/write bytes and spill first — they are the usual cause of a
  slow stage, not CPU.

## Staff engineer notes

- Learn to read the SQL tab's per-node metrics; "rows output" and "shuffle bytes"
  per operator localize a problem faster than staring at stage totals.

## 30-second revision

- Tabs: Jobs, Stages, SQL, Executors, Storage.
- Slow job? SQL (plan) → Stages (skew/spill/shuffle).

## Memory hooks

- **JSSES** — Jobs, Stages, SQL, Executors, Storage.
