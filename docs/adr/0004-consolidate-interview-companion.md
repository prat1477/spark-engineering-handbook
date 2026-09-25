---
title: "ADR-0004: Consolidate the two interview books into a single derived Interview Companion"
status: accepted
date: 2026-07-22
deciders: "@spark-handbook/doc-architects"
tags: [adr, structure, books, interview]
---

# ADR-0004: Consolidate the two interview books into a single derived Interview Companion

## Status

Accepted — 2026-07-22 (amends [ADR-0002](0002-four-book-architecture.md))

## Context

[ADR-0002](0002-four-book-architecture.md) created four books, two of which target
interviews: the **Interview Revision Guide** (Book 2) and the **Interview Cheat
Sheet** (Book 4). In practice these overlap heavily — both are interview-focused,
both are condensed, and both reference Book 1 rather than owning concepts. Keeping
two separate interview books doubles authoring effort and the risk of drift from
the source of truth, for little reader benefit.

We want one interview artifact that a senior engineer can use to revise any topic
in a few minutes, that stays trivially in sync with Engineering Mastery.

## Decision

1. **Replace Books 2 and 4 with a single Book 2 — Interview Companion.** The
   handbook now has **three books**: Engineering Mastery (1), Interview Companion
   (2), Production Playbook (3).
2. The Interview Companion is a **derived view** of Engineering Mastery, not an
   independent source of truth. It introduces **no new Spark concepts**.
3. It **mirrors Mastery one-to-one**: one Companion chapter per Mastery chapter,
   at the same module/lesson path, so numbering stays aligned and regeneration is
   mechanical.
4. Each Companion chapter uses a **fixed 12-section format** (Definition, Why it
   exists, Must remember, Interview traps, Frequently asked questions, Spark UI
   clues, Performance notes, Production notes, Staff engineer notes, 30-second
   revision, ASCII diagram, Memory hooks). See
   [`templates/chapter-interview-companion.md`](../../templates/chapter-interview-companion.md).
5. A Companion chapter is **regenerated whenever its source Mastery chapter
   changes**.

## Consequences

- **Positive:** one interview book instead of two; no duplicate interview
  chapters; content stays in sync because it is derived; aligned numbering makes
  "which chapter regenerates?" obvious.
- **Negative:** Book 2 must be regenerated when Book 1 changes (mitigated by the
  1:1 file mapping and CI link checking); historical references to Books 2 and 4
  had to be updated to the Interview Companion.
- ADR-0002's four-book decision is superseded on this point; its single-ownership
  principle still holds (concepts → Book 1, operations → Book 3, terms → glossary).

## Alternatives considered

- **Keep both interview books:** rejected — persistent overlap and double
  maintenance with no clear reader gain.
- **Fold interview content into Book 1:** rejected — the interview register and
  purpose differ from the canonical explanatory text, and it would clutter the
  source of truth.
