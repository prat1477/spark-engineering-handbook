---
title: "Companion 7 — Jobs, stages, and tasks"
description: Interview-companion recall for how an action expands into jobs, stages, and tasks.
status: draft
audience: advanced
tags: [module-1, interview, companion, jobs, stages, tasks]
owner: "@spark-handbook/maintainers"
created: 2026-07-22
updated: 2026-07-22
---

# Companion 7 — Jobs, stages, and tasks

**Canonical source:** [Mastery M1 L7 — Jobs, stages, and tasks](../../01-engineering-mastery/module-01-spark-architecture/07-jobs-stages-and-tasks.md).

## Definition

The units of execution: an [action](../../../90-reference/glossary.md#action)
creates a [job](../../../90-reference/glossary.md#job), which splits into
[stages](../../../90-reference/glossary.md#stage) at shuffle boundaries, each run
as a set of [tasks](../../../90-reference/glossary.md#task).

## Why it exists

Spark needs to map a high-level plan onto parallel work; this hierarchy is how it
does so and how you diagnose it.

## Must remember

- `Action → Job → Stages → Tasks`.
- One action ⇒ one job.
- Stage boundaries occur at **shuffles** (wide dependencies).
- **One task processes one partition.**

## Interview traps

- "One job per query." One job per *action*; a query with several actions creates
  several jobs.
- "Stages split at every transformation." Only at wide (shuffle) boundaries;
  narrow ops pipeline within a stage.
- "Tasks map to executors." Tasks map to *partitions*; the scheduler places them
  on executor cores.

## Frequently asked questions

- **Q: What causes a new stage?**
  **A:** A wide dependency (shuffle) — e.g. `groupBy`, `join`, `repartition`.
- **Q: How many tasks will a stage have?**
  **A:** As many as there are partitions of its input.

## Spark UI clues

- **Jobs → Stages → Tasks** drill-down; task count = partition count; a few
  long-running tasks among many fast ones signals skew.

## Performance notes

- Too few partitions underuses cores; too many creates scheduling overhead. Aim
  for tasks in the low hundreds of MB each.

## Staff engineer notes

- Counting the stages in a plan tells you the number of shuffles — the first-order
  cost of a job. Fewer stages usually means a cheaper job.

## 30-second revision

- Action → job → stages (split at shuffles) → tasks (one per partition).
- Stage count ≈ shuffle count ≈ cost.

## ASCII diagram

```text
Action
  └─ Job
      ├─ Stage 1 ──(shuffle)── Stage 2
      │    ├ Task ├ Task           ├ Task ├ Task
      └─ (1 task per partition)
```

## Memory hooks

- **AJST** — Action, Job, Stage, Task. Stages break where data must move.
