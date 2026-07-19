---
title: "Lesson 3 — Driver, executors, and worker nodes"
description: The roles of the driver, executors, and worker nodes in a Spark cluster.
status: draft
audience: beginner
tags: [module-1, architecture, driver, executor]
owner: "@spark-handbook/maintainers"
created: 2026-07-17
updated: 2026-07-17
---

# Lesson 3 — Driver, executors, and worker nodes

## Overview

A Spark application is split across one driver and many executors, which run on
worker nodes.

```mermaid
flowchart TD
  driver[Driver] --> e1[Executor]
  driver --> e2[Executor]
  subgraph w1[Worker node]
    e1
  end
  subgraph w2[Worker node]
    e2
  end
```

## Driver

The [driver](../../../90-reference/glossary.md#driver) owns the
[SparkContext](../../../90-reference/glossary.md#sparkcontext) and
[SparkSession](../../../90-reference/glossary.md#sparksession), runs
[Catalyst](../../../90-reference/glossary.md#catalyst), creates jobs, stages, and
tasks, schedules work, and collects results.

## Executors

[Executors](../../../90-reference/glossary.md#executor) run tasks, process
[partitions](../../../90-reference/glossary.md#partition), cache data, perform
shuffles, and return results.

One [task](../../../90-reference/glossary.md#task) processes exactly one partition.

## Worker nodes

[Worker nodes](../../../90-reference/glossary.md#worker-node) host one or more
executors.

## Key takeaways

- The driver plans and schedules; executors execute.
- Worker nodes are the machines that host executors.
- One task processes exactly one partition.

## See also

- Next: [SparkSession vs. SparkContext](04-sparksession-vs-sparkcontext.md)
- [Module 1 overview](index.md) · [Glossary](../../../90-reference/glossary.md)
