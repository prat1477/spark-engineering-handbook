---
title: "Companion 6 — DataFrames"
description: Interview-companion recall for what a DataFrame really represents.
status: draft
audience: advanced
tags: [module-1, interview, companion, dataframe]
owner: "@spark-handbook/maintainers"
created: 2026-07-22
updated: 2026-07-22
---

# Companion 6 — DataFrames

**Canonical source:** [Mastery M1 L6 — DataFrames](../../01-engineering-mastery/module-01-spark-architecture/06-dataframes.md).

## Definition

A [DataFrame](../../../90-reference/glossary.md#dataframe) is a schema plus a
logical plan — a *description of a computation*, not materialized data.

## Why it exists

The structured API gives Spark a schema and expression tree it can optimize with
Catalyst, unlike opaque RDD closures.

## Must remember

- A DataFrame = schema + logical plan; no data exists until an action runs.
- It compiles down to an RDD of rows after physical planning.
- Deep dive: [Evolution of Spark APIs](../module-02-apis-and-execution-internals/01-evolution-of-spark-apis.md).

## Interview traps

- "A DataFrame is a table in memory." It is a plan; nothing is materialized until
  an action (and then only what's needed).
- "DataFrame vs. RDD is just syntax." The difference is Catalyst optimization —
  DataFrames are optimized, RDD closures are not.

## Frequently asked questions

- **Q: What is a DataFrame under the hood?**
  **A:** A schema plus an optimizable logical plan; Catalyst turns it into a
  physical plan and then an `RDD[InternalRow]`.
- **Q: Why prefer DataFrames over RDDs?**
  **A:** Catalyst + Tungsten optimize them; you also get schema and SQL.

## Performance notes

- Prefer built-in column expressions over Python UDFs so Catalyst can optimize and
  Tungsten can run generated code.

## Staff engineer notes

- "A DataFrame is a query, not a table" is the framing that separates people who
  understand the engine from people who only use the API.

## 30-second revision

- DataFrame = schema + plan, not data.
- It becomes an RDD of rows only after physical planning.

## Memory hooks

- **A DataFrame is a query, not a table.**
