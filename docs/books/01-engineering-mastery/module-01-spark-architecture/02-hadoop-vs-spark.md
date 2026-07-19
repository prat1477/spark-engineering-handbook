---
title: "Lesson 2 — Hadoop vs. Spark"
description: How Apache Spark differs from Hadoop MapReduce.
status: draft
audience: beginner
tags: [module-1, foundations, hadoop, comparison]
owner: "@spark-handbook/maintainers"
created: 2026-07-17
updated: 2026-07-17
---

# Lesson 2 — Hadoop vs. Spark

## Overview

Spark addresses the main constraints of Hadoop MapReduce by changing how
intermediate data is handled and how work is scheduled.

| Aspect | Hadoop MapReduce | Apache Spark |
| --- | --- | --- |
| Intermediate data | Written to disk between steps | Kept in memory where possible |
| Execution model | Fixed map and reduce phases | DAG of stages |
| Scope | Batch processing | Unified engine (batch, SQL, streaming, ML) |

## Key takeaways

- The biggest practical difference is in-memory processing versus disk-based
  intermediate results.
- Spark's DAG execution and unified engine make it more flexible than MapReduce.

## See also

- Next: [Driver, executors, and worker nodes](03-driver-executors-and-worker-nodes.md)
- [Module 1 overview](index.md) · [Glossary](../../../90-reference/glossary.md)
