---
title: "Companion 3 — Driver, executors, and worker nodes"
description: Interview-companion recall for the roles of driver, executors, and worker nodes.
status: draft
audience: advanced
tags: [module-1, interview, companion, driver, executor]
owner: "@spark-handbook/maintainers"
created: 2026-07-22
updated: 2026-07-22
---

# Companion 3 — Driver, executors, and worker nodes

**Canonical source:** [Mastery M1 L3 — Driver, executors, and worker nodes](../../01-engineering-mastery/module-01-spark-architecture/03-driver-executors-and-worker-nodes.md).

## Definition

A Spark application is one [driver](../../../90-reference/glossary.md#driver)
coordinating many [executors](../../../90-reference/glossary.md#executor) that run
on [worker nodes](../../../90-reference/glossary.md#worker-node).

## Why it exists

Distributed work needs one planner/coordinator and many workers — separating
"decide what to do" from "do it" is the core of the model.

## Must remember

- **Driver:** owns SparkContext/SparkSession, runs Catalyst, builds jobs → stages
  → tasks, schedules them, collects results.
- **Executor:** runs tasks, processes partitions, caches data, does shuffles.
- **Worker node:** a machine that hosts one or more executors.
- **One task processes exactly one partition.**

## Interview traps

- "Executors schedule work." No — the driver plans and schedules; executors only
  execute what is pushed to them.
- "Worker node = executor." A worker node *hosts* executors; it is the machine,
  not the process.
- "The driver does the heavy computation." It coordinates; `collect()` to the
  driver on large data is a classic OOM cause.

## Frequently asked questions

- **Q: What runs where?**
  **A:** Planning/scheduling on the driver; data processing on executors across
  worker nodes.
- **Q: Why can `collect()` crash the driver?**
  **A:** It pulls all partitions into driver memory; use `take`/`limit`/writes
  instead.

## Spark UI clues

- **Executors** tab: per-executor cores, memory, task counts, and failures — the
  fastest read on skew and lost executors.

## Performance notes

- Total parallelism ≈ number of executors × cores per executor; size these to the
  partition count, not the other way around.

## Production notes

- Losing the driver kills the whole application; losing an executor triggers task
  retries and recompute from lineage.

## Staff engineer notes

- The driver is a single point of failure and a scheduling bottleneck at high task
  counts — huge numbers of tiny tasks pressure the driver, not the executors.

## 30-second revision

- Driver plans and schedules; executors execute; workers host executors.
- One task = one partition. Don't `collect()` big data.

## ASCII diagram

```text
        Driver (plans + schedules)
        /                 \
  Executor            Executor
 [worker node]       [worker node]
```

## Memory hooks

- **Plan / Run / Host** = Driver / Executor / Worker node.
