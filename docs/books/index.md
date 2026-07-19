---
title: The Four Books
description: Map of the four Spark handbook books, their canonical ownership, dependencies, and learning order.
status: scaffold
audience: all
tags: [books, architecture, toc, index]
owner: "@spark-handbook/maintainers"
created: 2026-07-09
updated: 2026-07-09
---

# The Four Books

The handbook is delivered as four complementary books. Each has a distinct
purpose and a **single, non-overlapping area of ownership** so that no chapter is
duplicated — condensed books reference the canonical ones instead of repeating
them (see [ADR-0002](../adr/0002-four-book-architecture.md)).

| # | Book | Purpose | Owns (canonical) |
| --- | --- | --- | --- |
| 1 | [Engineering Mastery](01-engineering-mastery/index.md) | Learn Spark deeply, end to end. | Concepts, internals, APIs, engineering technique. |
| 2 | [Interview Revision Guide](02-interview-revision-guide/index.md) | Revise and practice for interviews. | Revision framing, Q&A, applied exercises. |
| 3 | [Production Playbook](03-production-playbook/index.md) | Run Spark reliably in production. | Operations, deployment, observability, security. |
| 4 | [Interview Cheat Sheet](04-interview-cheat-sheet/index.md) | Recall fast under pressure. | Tables, one-liners, reference cards. |

## Canonical ownership (no duplicate chapters)

Every Spark topic lives in exactly one book:

- **Concepts, internals, and APIs** → Book 1.
- **Operational procedures and runbooks** → Book 3.
- **Interview revision and practice** → Book 2 (references Books 1 and 3).
- **Quick-reference cards** → Book 4 (references Books 1 and 3).
- **Terminology** → the shared [glossary](../90-reference/glossary.md).

Books 2 and 4 are *lenses*: they add framing (revision, recall) but never
redefine concepts.

## Cross-book dependencies

```mermaid
flowchart LR
  B1[Book 1<br/>Engineering Mastery]
  B3[Book 3<br/>Production Playbook]
  B2[Book 2<br/>Revision Guide]
  B4[Book 4<br/>Cheat Sheet]

  B1 --> B3
  B1 --> B2
  B3 --> B2
  B1 --> B4
  B3 --> B4
  B2 --> B4
```

- **Book 3** builds on Book 1 Parts I–VI.
- **Book 2** condenses Books 1 and 3 for interviews.
- **Book 4** is the terminal artifact, condensing everything above it.

## Global learning order

```mermaid
flowchart TD
  S([Start]) --> B1[Read Book 1<br/>Parts I → VIII]
  B1 --> OPS{Goal?}
  OPS -->|Operate in prod| B3[Read Book 3]
  OPS -->|Interview prep| B2[Read Book 2]
  B3 --> B2
  B2 --> B4[Skim Book 4<br/>before interview]
```

## Reading paths by persona

- **New Spark engineer:** Book 1 (Parts I–VI) → Book 3 (Parts I–III).
- **Interview candidate:** Book 1 (fast pass) → Book 2 → Book 4.
- **Platform / SRE:** Book 1 (Parts II, VI, VIII) → Book 3 (all).
- **Reference / on-call:** Book 4 and Book 3 Part IV, jumping to Book 1 as needed.

## Physical layout

Each book is a folder under `docs/books/NN-book-slug/`. Book folders are numbered
by the naming convention; Parts and Chapters are numbered inside each book's
table of contents. Chapter pages are added later, one Markdown file per chapter,
per the [naming conventions](../../standards/naming-conventions.md).
