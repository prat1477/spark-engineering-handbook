---
title: "Companion 4 — SparkSession vs. SparkContext"
description: Interview-companion recall for the difference between SparkSession and SparkContext.
status: draft
audience: advanced
tags: [module-1, interview, companion, sparksession, sparkcontext]
owner: "@spark-handbook/maintainers"
created: 2026-07-22
updated: 2026-07-22
---

# Companion 4 — SparkSession vs. SparkContext

**Canonical source:** [Mastery M1 L4 — SparkSession vs. SparkContext](../../01-engineering-mastery/module-01-spark-architecture/04-sparksession-vs-sparkcontext.md).

## Definition

Both are entry points at different levels:
[SparkSession](../../../90-reference/glossary.md#sparksession) is the high-level
DataFrame/SQL API; [SparkContext](../../../90-reference/glossary.md#sparkcontext)
manages distributed execution and owns the schedulers.

## Why it exists

SparkSession (Spark 2.0+) unified the older entry points (SQLContext,
HiveContext) into one façade over the SparkContext.

## Must remember

- **SparkSession** → DataFrames, SQL, catalog; the modern entry point.
- **SparkContext** → RDDs, cluster connection, DAG/task schedulers.
- **Many sessions can share one context.**

## Interview traps

- "They're interchangeable." The session is a higher-level façade; the context is
  the execution core underneath it.
- "You create a SparkContext yourself in modern Spark." Usually you build a
  SparkSession and reach the context via `spark.sparkContext` when needed.

## Frequently asked questions

- **Q: When do you still touch SparkContext directly?**
  **A:** For RDD APIs, `broadcast`/accumulators, or low-level cluster settings.
- **Q: Can two sessions share state?**
  **A:** They share the SparkContext but have isolated catalogs/temp views —
  useful for multi-tenant apps.

## Production notes

- One long-lived SparkSession per application is the norm; creating many contexts
  in one JVM is not supported.

## Staff engineer notes

- The split mirrors the API layers: the session is where Catalyst/DataFrame logic
  lives; the context is where scheduling and RDD execution live.

## 30-second revision

- Session = SQL/DataFrame API façade. Context = execution + schedulers.
- Many sessions, one context.

## Memory hooks

- **Session speaks SQL; Context commands the cluster.**
