---
title: "ADR-0003: Author content as modules of lessons within books"
status: accepted
date: 2026-07-17
deciders: "@spark-handbook/doc-architects"
tags: [adr, structure, modules, content]
---

# ADR-0003: Author content as modules of lessons within books

## Status

Accepted — 2026-07-17 (builds on [ADR-0002](0002-four-book-architecture.md))

## Context

Source material arrives as **modules**, each containing multiple **lessons**
(for example, "Module 1 — Spark Architecture & Execution Fundamentals" with 12
lessons). The Phase 2 architecture organizes each book conceptually into
Parts → Chapters → Sections. We need to ingest module-based material without
losing its cohesion and without abandoning the conceptual chapter map.

## Decision

1. Within a book, content is authored and delivered as **modules of lessons**.
   A module is a folder `module-NN-slug/` containing an `index.md` and one file
   per lesson, named `NN-lesson-slug.md`.
2. **Lesson files are numbered** (`01…`), because lessons have a strong inherent
   sequence and are rarely reordered. This is a deliberate exception to the
   "don't number content files" rule for chapters.
3. The book's **Parts/Chapters TOC remains** as the conceptual syllabus. Each
   module `index.md` maps its lessons to the chapters they cover, so both the
   module view and the chapter map stay in sync.
4. Terminology is unchanged from [`BOOK_STATUS.md`](../../BOOK_STATUS.md): a
   *lesson* is a discrete authored unit; integrated lessons are tracked there.

## Consequences

- **Positive:** module-based source integrates cleanly and cohesively; lessons
  are cross-referenced to the canonical chapter map; ordering is explicit;
  future modules follow one predictable pattern.
- **Negative:** two views coexist (modules and the chapter map) and must be kept
  aligned; numbered lesson files mean a rename is needed if a lesson is
  re-sequenced (acceptable given lessons rarely move).

## Alternatives considered

- **Distribute lessons directly into chapters:** fits the Phase 2 TOC exactly but
  fragments a cohesive module across many parts.
- **One page per module:** simplest, but loses per-lesson granularity and the
  lesson-level tracking we defined for progress.
