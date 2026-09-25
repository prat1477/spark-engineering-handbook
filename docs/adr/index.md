---
title: Architecture Decision Records
description: Index of decisions about the handbook and its documentation system.
status: living
audience: contributor
tags: [adr, decisions, index]
owner: "@spark-handbook/doc-architects"
created: 2026-07-09
updated: 2026-07-09
---

# Architecture Decision Records (ADRs)

ADRs capture *significant* decisions — about the documentation system now, and
about handbook content organization later — along with the context and
consequences. They give future contributors the "why," not just the "what."

We use [MADR](https://adr.github.io/madr/)-style records. Create a new one by
copying the [ADR template](../../templates/adr.md).

## When to write an ADR

Write one when a decision:

- is hard or expensive to reverse,
- affects the whole repository (structure, tooling, conventions), or
- resolves a debate that will otherwise be re-litigated.

## Numbering & lifecycle

- Files are named `NNNN-kebab-title.md` with a zero-padded, monotonically
  increasing number.
- Status flows: `proposed` → `accepted` → (later) `deprecated` or `superseded`.
- Never delete an ADR. Superseded records stay and link to their replacement.

## Log

| ADR | Title | Status | Date |
| --- | --- | --- | --- |
| [0001](0001-use-numbered-sections-and-madr.md) | Use numbered sections and MADR-style ADRs | accepted | 2026-07-09 |
| [0002](0002-four-book-architecture.md) | Organize the handbook as four books with single-ownership | accepted (amended by 0004) | 2026-07-09 |
| [0003](0003-module-lesson-content-model.md) | Author content as modules of lessons within books | accepted | 2026-07-17 |
| [0004](0004-consolidate-interview-companion.md) | Consolidate the two interview books into a single derived Interview Companion | accepted | 2026-07-22 |
