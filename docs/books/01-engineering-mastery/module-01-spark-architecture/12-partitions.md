---
title: "Lesson 12 — Partitions"
description: How partitions determine parallelism, and storage vs. execution partitions.
status: draft
audience: beginner
tags: [module-1, partitions, parallelism]
owner: "@spark-handbook/maintainers"
created: 2026-07-17
updated: 2026-07-17
---

# Lesson 12 — Partitions

## Overview

[Partitions](../../../90-reference/glossary.md#partition) determine how work is
split into [tasks](../../../90-reference/glossary.md#task).

- `spark.range()` uses `SparkContext.defaultParallelism` unless explicitly
  configured.
- Storage partitions (on disk) are different from execution partitions (at
  runtime).

## Key takeaways

- Partition count drives task count and therefore parallelism.
- Do not conflate storage partitions with execution partitions.

## See also

- Back to the [Module 1 overview](index.md)
- [Glossary](../../../90-reference/glossary.md)
