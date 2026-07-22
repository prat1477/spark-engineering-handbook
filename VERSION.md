# Version

Single source of truth for the **current version** of the handbook and each of
its four books. Update this file at every release, then tag the commit
(see [versioning strategy](standards/versioning-strategy.md)).

## Current version

| Scope | Version | Stage |
| --- | --- | --- |
| Handbook (overall) | 0.3.0 | Module 2 integrated (APIs & execution internals) |

Version numbering follows [Semantic Versioning](https://semver.org/) adapted for
documentation (MAJOR = breaking restructure, MINOR = new content, PATCH =
corrections). `0.x` signals pre-first-release: structure exists, content is being
built.

## Book versions

Books were **initialized at 0.1.0**; a book moves to `0.2.0` when its first
content lands. Per-book status lives in [`BOOK_STATUS.md`](BOOK_STATUS.md).

| # | Book | Version | Stage |
| --- | --- | --- | --- |
| 1 | [Engineering Mastery](docs/books/01-engineering-mastery/index.md) | 0.3.0 | Drafting (Modules 1–2 integrated) |
| 2 | [Interview Revision Guide](docs/books/02-interview-revision-guide/index.md) | 0.1.0 | Scaffold (TOC only) |
| 3 | [Production Playbook](docs/books/03-production-playbook/index.md) | 0.1.0 | Scaffold (TOC only) |
| 4 | [Interview Cheat Sheet](docs/books/04-interview-cheat-sheet/index.md) | 0.1.0 | Scaffold (TOC only) |

## Release history

Reader-facing details of each release are in [`CHANGELOG.md`](CHANGELOG.md); the
forward plan is in [`ROADMAP.md`](ROADMAP.md).

| Version | Date | Summary |
| --- | --- | --- |
| 0.3.0 | 2026-07-21 | Integrated Module 2 Lesson 1 (Evolution of Spark APIs) into Book 1; added 12 glossary terms. |
| 0.2.0 | 2026-07-17 | Integrated Module 1 (Spark Architecture & Execution Fundamentals, 12 lessons) into Book 1; seeded the glossary. |
| 0.1.0 | 2026-07-10 | Repository initialized: documentation system, four-book architecture, authoring standards, templates, and tracking files. |
