---
title: "ADR-0002: Organize the handbook as four books with single-ownership"
status: accepted
date: 2026-07-09
deciders: "@spark-handbook/doc-architects"
tags: [adr, structure, books]
---

# ADR-0002: Organize the handbook as four books with single-ownership

## Status

Accepted — 2026-07-09 (refines [ADR-0001](0001-use-numbered-sections-and-madr.md))

> **Amended by [ADR-0004](0004-consolidate-interview-companion.md) (2026-07-22):**
> the two interview books (2 — Revision Guide and 4 — Cheat Sheet) are consolidated
> into a single derived **Interview Companion** (Book 2). The handbook now has
> **three books**. The single-ownership principle below still holds.

## Context

Phase 1 created generic numbered sections (`00-foundations` … `50-patterns`) as a
first-draft, single-book structure. Phase 2 requires four distinct deliverables
with different audiences — a comprehensive learning book, an interview revision
guide, a production playbook, and an interview cheat sheet. A single flat
structure cannot serve these audiences, and naive duplication across four books
would create maintenance drift and duplicate chapters.

## Decision

1. Organize content as **four books** under `docs/books/NN-book-slug/`:
   Engineering Mastery (1), Interview Revision Guide (2), Production Playbook (3),
   Interview Cheat Sheet (4).
2. Give each book **single, non-overlapping canonical ownership**:
   - Concepts/internals/APIs → Book 1.
   - Operations → Book 3.
   - Interview revision → Book 2 (references 1 and 3).
   - Quick reference → Book 4 (references 1 and 3).
   - Terminology → the shared glossary.
3. Books 2 and 4 are **lenses**: they add framing but never redefine concepts.
4. **Remove** the Phase 1 generic section folders, which the book structure
   supersedes. Keep `docs/90-reference/` (shared) and `docs/adr/`.

## Consequences

- **Positive:** no duplicate chapters; each topic has one home; condensed books
  stay in sync with canonical sources via cross-references; each audience gets a
  purpose-built path.
- **Negative:** cross-book references must be maintained (mitigated by the
  [cross-reference strategy](../../standards/cross-reference-strategy.md) and link
  checking); contributors must know which book owns a topic (documented in the
  [books map](../books/index.md)).

## Alternatives considered

- **One book with audience tags:** simpler tree, but cannot present four
  distinct reading experiences and tables of contents.
- **Four fully independent books:** clear separation but heavy duplication and
  guaranteed drift.
