---
title: "Lesson 1 — Why Spark"
description: Why Apache Spark was created and the problems it set out to solve.
status: draft
audience: beginner
tags: [module-1, foundations, why-spark]
owner: "@spark-handbook/maintainers"
created: 2026-07-17
updated: 2026-07-17
---

# Lesson 1 — Why Spark

## Overview

Apache Spark was created to overcome the limitations of Hadoop MapReduce. It does
so with three core ideas:

- **In-memory processing** — intermediate data can stay in memory instead of
  being written to disk between steps.
- **DAG execution** — work is expressed as a directed acyclic graph of stages
  rather than rigid map-and-reduce phases.
- **A unified analytics engine** — batch, SQL, streaming, and machine learning
  share one engine and API surface.

## Key takeaways

- Spark exists to be faster and more flexible than MapReduce.
- In-memory processing, DAG execution, and a unified engine are the defining
  advantages.

## See also

- Next: [Hadoop vs. Spark](02-hadoop-vs-spark.md)
- [Module 1 overview](index.md) · [Glossary](../../../90-reference/glossary.md)
