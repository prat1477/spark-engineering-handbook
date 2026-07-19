---
title: "Lesson 10 — End-to-end execution"
description: The full path from PySpark code to results.
status: draft
audience: beginner
tags: [module-1, execution, end-to-end]
owner: "@spark-handbook/maintainers"
created: 2026-07-17
updated: 2026-07-17
---

# Lesson 10 — End-to-end execution

## Overview

Putting the pieces together, a query flows from code to results like this:

```mermaid
flowchart TD
  pyspark[PySpark] --> session[SparkSession]
  session --> catalyst[Catalyst]
  catalyst --> logical[Logical plan]
  logical --> optimized[Optimized plan]
  optimized --> physical[Physical plan]
  physical --> context[SparkContext]
  context --> dag[DAG scheduler]
  dag --> tasksched[Task scheduler]
  tasksched --> executors[Executors]
  executors --> results[Results]
```

## Key takeaways

- Code enters through the SparkSession and is optimized by Catalyst into a
  physical plan.
- SparkContext, the DAG scheduler, and the task scheduler drive execution on the
  executors, which return results.

## See also

- Next: [Spark UI basics](11-spark-ui-basics.md)
- [Module 1 overview](index.md) · [Glossary](../../../90-reference/glossary.md)
