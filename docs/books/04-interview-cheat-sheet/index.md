---
title: "Book 4 — Spark Interview Cheat Sheet"
description: Complete table of contents for the ultra-condensed quick-reference cheat sheet.
status: scaffold
audience: practitioner
tags: [book, interview, cheat-sheet, reference, toc]
owner: "@spark-handbook/maintainers"
created: 2026-07-09
updated: 2026-07-09
---

# Book 4 — Spark Interview Cheat Sheet

The **most condensed** book: tables, one-liners, decision aids, and reference
cards for last-minute review. It contains no explanations — every entry points
back to a canonical chapter in [Book 1](../01-engineering-mastery/index.md) or
[Book 3](../03-production-playbook/index.md), and terms resolve to the shared
[glossary](../../90-reference/glossary.md).

- **Role:** rapid recall and lookup.
- **Chapter numbering:** continuous (`1…14`), grouped into Parts.
- Placeholders only.

---

## Part I — Architecture Cheat Sheets

### Chapter 1: Components and Roles

_Canonical: Book 1 Chapter 4._

- 1.1 Driver, Executor, Cluster Manager (table)
- 1.2 Deploy Modes at a Glance

### Chapter 2: Execution Flow

_Canonical: Book 1 Chapter 5._

- 2.1 Job → Stage → Task (one-pager)
- 2.2 Narrow vs. Wide Dependencies (table)

---

## Part II — API Cheat Sheets

### Chapter 3: RDD Operations

_Canonical: Book 1 Chapter 8._

- 3.1 Transformations Quick List
- 3.2 Actions Quick List

### Chapter 4: DataFrame and Dataset Operations

_Canonical: Book 1 Chapter 9._

- 4.1 Common Operations Quick List
- 4.2 Column and Expression Snippets

### Chapter 5: Spark SQL Functions

_Canonical: Book 1 Chapter 10._

- 5.1 Aggregate and Window Functions
- 5.2 String, Date, and Math Functions

---

## Part III — Performance Cheat Sheets

### Chapter 6: Tuning Knobs and Configurations

_Canonical: Book 1 Chapter 23._

- 6.1 Top Configuration Properties (table)
- 6.2 Defaults Worth Memorizing

### Chapter 7: Join Strategy Selection

_Canonical: Book 1 Chapter 21._

- 7.1 Strategy Comparison (table)
- 7.2 Selection Flowchart

### Chapter 8: Partitioning Rules of Thumb

_Canonical: Book 1 Chapter 20._

- 8.1 Sizing Heuristics
- 8.2 `repartition` vs. `coalesce` (table)

---

## Part IV — Streaming Cheat Sheets

### Chapter 9: Output Modes, Triggers, and Watermarks

_Canonical: Book 1 Chapters 16–17._

- 9.1 Output Modes and Sinks (table)
- 9.2 Triggers and Watermark Rules

---

## Part V — Reference Cards

### Chapter 10: `spark-submit` and CLI Flags

_Canonical: Book 1 Chapter 2; Book 3 Chapter 7._

- 10.1 Essential Flags (table)
- 10.2 Common Invocations

### Chapter 11: Key Configuration Properties

_Canonical: Book 1 Chapter 23._

- 11.1 Memory and Cores
- 11.2 Shuffle and AQE
- 11.3 Dynamic Allocation

### Chapter 12: Spark UI Quick Guide

_Canonical: Book 1 Chapter 19._

- 12.1 Tabs and What They Tell You
- 12.2 Symptom → Where to Look (table)

---

## Part VI — Quick Answers

### Chapter 13: One-Line Definitions

_Canonical: [Glossary](../../90-reference/glossary.md)._

- 13.1 Core Terms
- 13.2 Performance Terms
- 13.3 Streaming Terms

### Chapter 14: Decision Flowcharts

_Canonical: cross-references throughout._

- 14.1 Choosing an API
- 14.2 Choosing a Join Strategy
- 14.3 Diagnosing a Slow Job

---

## Learning path

```mermaid
flowchart LR
  M[Book 1 & 3<br/>canonical] -.-> C[Cheat Sheet]
  R[Book 2<br/>Revision Guide] --> C
```

- The cheat sheet is the **final** artifact: use it after Books 1–2, in the
  hours before an interview.
- Every card links back to its canonical chapter for the "why."
