---
title: "ADR-0001: Use numbered sections and MADR-style ADRs"
status: accepted
date: 2026-07-09
deciders: "@spark-handbook/doc-architects"
tags: [adr, structure]
---

# ADR-0001: Use numbered sections and MADR-style ADRs

## Status

Accepted — 2026-07-09

## Context

The handbook will grow over many months and be refactored repeatedly. We need a
structure that gives a stable reading order, tolerates insertion of new topics
without renumbering everything, and records why organizational choices were
made.

## Decision

1. Organize `docs/` into **numbered top-level sections** using tens
   (`00`, `10`, `20`, …). Gaps leave room to insert sections later without a
   mass rename.
2. Record significant decisions as **MADR-style ADRs** under `docs/adr/`, using
   sequential four-digit numbers that are never reused or deleted.

## Consequences

- **Positive:** predictable ordering; low-friction insertion; a durable record
  of rationale; cross-references remain stable because slugs, not positions,
  are what links target.
- **Negative:** numeric prefixes appear in paths and must be maintained by
  convention; contributors must learn the numbering scheme (documented in
  [naming conventions](../../standards/naming-conventions.md)).

## Alternatives considered

- **Flat, unnumbered folders:** simpler paths but no inherent ordering and
  noisy diffs when reordering.
- **Strictly sequential numbering (1, 2, 3):** forces renames on every
  insertion, which breaks links and history.
