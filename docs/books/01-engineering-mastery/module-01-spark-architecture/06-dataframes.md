---
title: "Lesson 6 — DataFrames"
description: What a DataFrame represents at a high level.
status: draft
audience: beginner
tags: [module-1, apis, dataframe]
owner: "@spark-handbook/maintainers"
created: 2026-07-17
updated: 2026-07-17
---

# Lesson 6 — DataFrames

## Overview

A [DataFrame](../../../90-reference/glossary.md#dataframe) represents a schema and
a logical plan, not materialized data.

## Key takeaways

- A DataFrame is a schema plus a logical plan.
- Because of [lazy evaluation](../../../90-reference/glossary.md#lazy-evaluation),
  no data is materialized until an action runs.

## See also

- Next: [Jobs, stages, and tasks](07-jobs-stages-and-tasks.md)
- [Module 1 overview](index.md) · [Glossary](../../../90-reference/glossary.md)
