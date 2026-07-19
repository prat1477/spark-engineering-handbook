---
title: "Lesson 4 — SparkSession vs. SparkContext"
description: The difference between SparkSession and SparkContext and how they relate.
status: draft
audience: beginner
tags: [module-1, architecture, sparksession, sparkcontext]
owner: "@spark-handbook/maintainers"
created: 2026-07-17
updated: 2026-07-17
---

# Lesson 4 — SparkSession vs. SparkContext

## Overview

Both are entry points, but at different levels.

- [SparkSession](../../../90-reference/glossary.md#sparksession) provides the
  DataFrame and SQL API.
- [SparkContext](../../../90-reference/glossary.md#sparkcontext) manages
  distributed execution and owns the schedulers.

Multiple SparkSessions can share one SparkContext.

## Key takeaways

- SparkSession is the high-level SQL/DataFrame entry point.
- SparkContext manages execution and owns the schedulers.
- Many sessions, one context.

## See also

- Next: [Lazy evaluation](05-lazy-evaluation.md)
- [Module 1 overview](index.md) · [Glossary](../../../90-reference/glossary.md)
