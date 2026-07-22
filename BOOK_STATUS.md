# Book Status

Progress dashboard for the four books. Update this file whenever a chapter is
started, integrated, or refactored. It is the operational companion to
[`VERSION.md`](VERSION.md) (versions) and [`ROADMAP.md`](ROADMAP.md) (plan).

> [!NOTE]
> **Terminology.** A _lesson_ is a discrete authored unit of content (typically a
> chapter or a major section) that has been written and merged into a book.
> _Integrated_ = written and merged. _Pending_ = planned in the table of contents
> but not yet written.

## Overview

| # | Book | Version | Stage | Chapters completed | Lessons integrated |
| --- | --- | --- | --- | --- | --- |
| 1 | [Engineering Mastery](docs/books/01-engineering-mastery/index.md) | 0.3.0 | Drafting | 0 / 31 | 13 |
| 2 | [Interview Revision Guide](docs/books/02-interview-revision-guide/index.md) | 0.1.0 | Scaffold | 0 / 19 | 0 |
| 3 | [Production Playbook](docs/books/03-production-playbook/index.md) | 0.1.0 | Scaffold | 0 / 25 | 0 |
| 4 | [Interview Cheat Sheet](docs/books/04-interview-cheat-sheet/index.md) | 0.1.0 | Scaffold | 0 / 14 | 0 |

Stages: `Scaffold` (TOC only) → `Drafting` → `Review` → `Stable`.

---

## Book 1 — Engineering Mastery

- **Version:** 0.3.0
- **Modules integrated:**
  [Module 1 — Spark Architecture and Execution Fundamentals](docs/books/01-engineering-mastery/module-01-spark-architecture/index.md)
  (12 lessons) and
  [Module 2 — Spark APIs and Query Execution Internals](docs/books/01-engineering-mastery/module-02-apis-and-execution-internals/index.md)
  (1 lesson so far).
- **Completed chapters:** _None fully complete yet (integrated lessons map to
  Chapters 1, 3, 4, 5, 7, 8, 9, 19, 20, and 24)._
- **Lessons integrated:** _13 — the 12 Module 1 lessons plus Module 2 Lesson 1._
- **Pending lessons:** _The remaining chapters and Module 2 lessons — see the
  [table of contents](docs/books/01-engineering-mastery/index.md)._

## Book 2 — Interview Revision Guide

- **Version:** 0.1.0
- **Completed chapters:** _None yet (0 / 19)._
- **Lessons integrated:** _None yet._
- **Pending lessons:** _All 19 chapters — see the
  [table of contents](docs/books/02-interview-revision-guide/index.md)._

## Book 3 — Production Playbook

- **Version:** 0.1.0
- **Completed chapters:** _None yet (0 / 25)._
- **Lessons integrated:** _None yet._
- **Pending lessons:** _All 25 chapters — see the
  [table of contents](docs/books/03-production-playbook/index.md)._

## Book 4 — Interview Cheat Sheet

- **Version:** 0.1.0
- **Completed chapters:** _None yet (0 / 14)._
- **Lessons integrated:** _None yet._
- **Pending lessons:** _All 14 sections — see the
  [table of contents](docs/books/04-interview-cheat-sheet/index.md)._

---

## Refactoring history

Structural changes to the handbook and its books. Detail lives in the linked
[ADRs](docs/adr/index.md) and [`CHANGELOG.md`](CHANGELOG.md).

| Date | Change | Reference |
| --- | --- | --- |
| 2026-07-09 | Adopted numbered sections and MADR-style ADRs | [ADR-0001](docs/adr/0001-use-numbered-sections-and-madr.md) |
| 2026-07-09 | Replaced generic sections with the four-book architecture | [ADR-0002](docs/adr/0002-four-book-architecture.md) |
| 2026-07-17 | Adopted modules-of-lessons content model; integrated Module 1 | [ADR-0003](docs/adr/0003-module-lesson-content-model.md) |
| _YYYY-MM-DD_ | _Placeholder — next structural change._ | _—_ |

## Future improvements

Tracked in [`ROADMAP.md`](ROADMAP.md).
