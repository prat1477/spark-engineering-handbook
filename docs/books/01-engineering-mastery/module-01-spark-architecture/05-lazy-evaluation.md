---
title: "Lesson 5 — Lazy evaluation"
description: How Spark defers computation until an action is called.
status: draft
audience: beginner
tags: [module-1, foundations, lazy-evaluation]
owner: "@spark-handbook/maintainers"
created: 2026-07-17
updated: 2026-07-17
---

# Lesson 5 — Lazy evaluation

## Overview

Spark uses [lazy evaluation](../../../90-reference/glossary.md#lazy-evaluation):

- [Transformations](../../../90-reference/glossary.md#transformation) build a
  logical plan only.
- Execution begins when an [action](../../../90-reference/glossary.md#action) is
  called.

## Key takeaways

- Transformations are lazy; they add to the plan without running.
- An action triggers execution of the accumulated plan.

## See also

- Next: [DataFrames](06-dataframes.md)
- [Module 1 overview](index.md) · [Glossary](../../../90-reference/glossary.md)
