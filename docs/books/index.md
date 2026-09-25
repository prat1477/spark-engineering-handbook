---
title: The Three Books
description: Map of the three Spark handbook books, their canonical ownership, dependencies, and learning order.
status: draft
audience: all
tags: [books, architecture, toc, index]
owner: "@spark-handbook/maintainers"
created: 2026-07-09
updated: 2026-07-22
---

# The Three Books

The handbook is delivered as three complementary books. Book 1 is the **single
source of truth**; Book 2 is a **derived view** of it for interviews; Book 3 owns
operations. No concept is duplicated — condensed content references the canonical
chapter instead of repeating it (see
[ADR-0002](../adr/0002-four-book-architecture.md) and
[ADR-0004](../adr/0004-consolidate-interview-companion.md)).

| # | Book | Purpose | Owns (canonical) |
| --- | --- | --- | --- |
| 1 | [Engineering Mastery](01-engineering-mastery/index.md) | Learn Spark deeply, end to end. | Concepts, internals, APIs, engineering technique. |
| 2 | [Interview Companion](02-interview-companion/index.md) | Revise any topic in minutes for interviews. | Interview framing (derived from Book 1). |
| 3 | [Production Playbook](03-production-playbook/index.md) | Run Spark reliably in production. | Operations, deployment, observability, security. |

## Canonical ownership (no duplicate chapters)

Every Spark topic lives in exactly one book:

- **Concepts, internals, and APIs** → Book 1.
- **Operational procedures and runbooks** → Book 3.
- **Interview framing and recall** → Book 2, **derived** from Book 1.
- **Terminology** → the shared [glossary](../90-reference/glossary.md).

Book 2 is a *lens*: each chapter compresses one Book 1 chapter and introduces no
new concepts. When a Book 1 chapter changes, its Book 2 companion is regenerated.

## Cross-book dependencies

```mermaid
flowchart LR
  B1[Book 1<br/>Engineering Mastery]
  B3[Book 3<br/>Production Playbook]
  B2[Book 2<br/>Interview Companion]

  B1 --> B3
  B1 --> B2
  B3 --> B2
```

- **Book 3** builds on Book 1 Parts I–VI.
- **Book 2** is derived from Book 1 (and references Book 3 where operations matter
  for interviews).

## Global learning order

```mermaid
flowchart TD
  S([Start]) --> B1[Read Book 1<br/>Parts I → VIII]
  B1 --> OPS{Goal?}
  OPS -->|Operate in prod| B3[Read Book 3]
  OPS -->|Interview prep| B2[Revise with Book 2]
  B3 --> B2
```

## Reading paths by persona

- **New Spark engineer:** Book 1 (Parts I–VI) → Book 3 (Parts I–III).
- **Interview candidate:** Book 1 (fast pass) → Book 2 (revise) → Book 2 30-second
  reviews before the interview.
- **Platform / SRE:** Book 1 (Parts II, VI, VIII) → Book 3 (all).
- **Reference / on-call:** Book 3 Part IV, jumping to Book 1 as needed.

## Physical layout

Each book is a folder under `docs/books/NN-book-slug/`. Book folders are numbered
by the naming convention; Parts and Chapters are numbered inside each book's
table of contents. Content is authored one Markdown file per lesson/chapter, per
the [naming conventions](../../standards/naming-conventions.md).
