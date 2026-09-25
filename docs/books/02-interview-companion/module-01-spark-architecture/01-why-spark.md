---
title: "Companion 1 — Why Spark"
description: Interview-companion recall for why Apache Spark exists and what problems it solves.
status: draft
audience: advanced
tags: [module-1, interview, companion, why-spark]
owner: "@spark-handbook/maintainers"
created: 2026-07-22
updated: 2026-07-22
---

# Companion 1 — Why Spark

**Canonical source:** [Mastery M1 L1 — Why Spark](../../01-engineering-mastery/module-01-spark-architecture/01-why-spark.md).

## Definition

Apache Spark is a distributed analytics engine that keeps intermediate data in
memory and expresses work as a DAG of stages, unifying batch, SQL, streaming, and
ML behind one API.

## Why it exists

To overcome Hadoop MapReduce's disk-bound, rigid map-and-reduce model — Spark is
faster (in-memory) and more flexible (arbitrary DAGs, one engine).

## Must remember

- Three defining ideas: **in-memory processing, DAG execution, unified engine**.
- Faster than MapReduce mainly by *not* writing intermediate data to disk between
  steps.

## Interview traps

- "Spark is always faster than MapReduce." Only when it avoids disk I/O — iterative
  and multi-stage jobs win most; a single pass that spills narrows the gap.
- "Spark is in-memory only." It spills to disk when data exceeds memory.

## Frequently asked questions

- **Q: Why is Spark faster than MapReduce?**
  **A:** It keeps intermediate results in memory and pipelines narrow operations
  within a stage instead of writing to HDFS between every map and reduce.
- **Q: What does "unified engine" mean?**
  **A:** Batch, SQL, Structured Streaming, and MLlib share one runtime and API,
  so you do not stitch together separate systems.

## Performance notes

- The win is avoided disk writes plus stage-internal pipelining of narrow ops.
- Benefit shrinks for single-pass jobs that must spill.

## Production notes

- Most organizations run Spark through orchestrated jobs and internal platforms,
  not interactive notebooks.

## Staff engineer notes

- Spark's real advantage is the *execution model* (DAG + in-memory + Catalyst),
  not "memory" as a feature. Frame it as "fewer materializations," not "RAM."

## 30-second revision

- Spark = in-memory + DAG + unified engine, built to beat MapReduce.
- Speed comes from skipping between-step disk writes, not from RAM alone.

## Memory hooks

- **MDU** — **M**emory, **D**AG, **U**nified.
