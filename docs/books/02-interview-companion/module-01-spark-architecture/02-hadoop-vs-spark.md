---
title: "Companion 2 — Hadoop vs. Spark"
description: Interview-companion recall for how Spark differs from Hadoop MapReduce.
status: draft
audience: advanced
tags: [module-1, interview, companion, hadoop, comparison]
owner: "@spark-handbook/maintainers"
created: 2026-07-22
updated: 2026-07-22
---

# Companion 2 — Hadoop vs. Spark

**Canonical source:** [Mastery M1 L2 — Hadoop vs. Spark](../../01-engineering-mastery/module-01-spark-architecture/02-hadoop-vs-spark.md).

## Definition

The comparison of Spark against Hadoop MapReduce along how intermediate data is
handled, how work is scheduled, and how much each engine covers.

## Why it exists

Interviewers use it to check whether you understand *why* Spark improved on
MapReduce rather than just that it did.

## Must remember

| Aspect | Hadoop MapReduce | Apache Spark |
| --- | --- | --- |
| Intermediate data | Written to disk between steps | Kept in memory where possible |
| Execution model | Fixed map and reduce phases | DAG of stages |
| Scope | Batch only | Unified (batch, SQL, streaming, ML) |

## Interview traps

- "Spark replaces all of Hadoop." It replaces MapReduce (compute); it still uses
  HDFS/YARN and the Hadoop ecosystem for storage and resource management.
- "MapReduce is obsolete." It is still reasonable for single-pass, disk-bound
  batch jobs where memory buys little.

## Frequently asked questions

- **Q: What is the single biggest difference?**
  **A:** In-memory intermediate data vs. disk-based — Spark avoids the HDFS
  round-trip MapReduce does between phases.
- **Q: Does Spark need Hadoop?**
  **A:** No. It can run standalone or on Kubernetes and read from many stores;
  Hadoop (HDFS/YARN) is one option, not a requirement.

## Performance notes

- MapReduce materializes to disk between every phase; Spark pipelines narrow work
  inside a stage and only shuffles (to disk) at wide boundaries.

## Production notes

- "Spark on YARN reading HDFS" is still common in on-prem estates; cloud estates
  lean to object storage + Kubernetes.

## Staff engineer notes

- The distinction is *scheduling flexibility*, not just memory: a DAG lets Spark
  fuse and reorder work that MapReduce's rigid two-phase model cannot.

## 30-second revision

- Memory vs. disk between steps; DAG vs. fixed map/reduce; unified vs. batch-only.
- Spark replaces MapReduce, not all of Hadoop.

## Memory hooks

- **Disk-DAG-Domain** — the three axes: storage of intermediates, execution shape,
  scope of workloads.
