---
title: Spark Engineering Handbook
description: Home page and reading map for the Spark Engineering Handbook.
status: stable
audience: all
tags: [home, index]
owner: "@spark-handbook/maintainers"
created: 2026-07-09
updated: 2026-07-09
---

# Spark Engineering Handbook

A long-term, versioned handbook for engineering with Apache Spark — built to
grow, be refactored, and stay trustworthy over many months.

> **Status.** The documentation *system* and the *architecture* — three books with
> full tables of contents — are in place, and content authoring is under way
> (Book 1 Modules 1–2; Book 2 derived companions).

## How this handbook is organized

The handbook is delivered as **three complementary books** under
[`docs/books/`](books/index.md). Each has a distinct audience and a single,
non-overlapping area of ownership so no chapter is duplicated (see
[ADR-0002](adr/0002-four-book-architecture.md) and
[ADR-0004](adr/0004-consolidate-interview-companion.md)).

| # | Book | Purpose |
| --- | --- | --- |
| 1 | [Engineering Mastery](books/01-engineering-mastery/index.md) | Learn Spark deeply, end to end (source of truth). |
| 2 | [Interview Companion](books/02-interview-companion/index.md) | Revise any topic in minutes (derived from Book 1). |
| 3 | [Production Playbook](books/03-production-playbook/index.md) | Run Spark reliably in production. |

See the [books map](books/index.md) for canonical ownership, cross-book
dependencies, and learning order. Shared reference material lives under
[`90-reference`](90-reference/index.md).

## Meta

- **Decisions** — architectural choices are recorded as
  [ADRs](adr/index.md).
- **How to contribute** — see [`CONTRIBUTING.md`](../CONTRIBUTING.md).
- **The documentation system** — the rules that keep this repository
  maintainable live under [`standards/`](../standards/).
- **What changed** — see the [`CHANGELOG.md`](../CHANGELOG.md).

## Reading paths

Curated, per-persona reading paths (new engineer, interview candidate,
platform/SRE, on-call) are maintained in the
[books map](books/index.md#reading-paths-by-persona).
