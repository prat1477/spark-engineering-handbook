# Version

Single source of truth for the **current version** of the handbook and each of
its three books. Update this file at every release, then tag the commit
(see [versioning strategy](standards/versioning-strategy.md)).

## Current version

| Scope | Version | Stage |
| --- | --- | --- |
| Handbook (overall) | 0.9.0 | Module 2 Lesson 6 (EXPLAIN and physical plan reading) integrated |

Version numbering follows [Semantic Versioning](https://semver.org/) adapted for
documentation (MAJOR = breaking restructure, MINOR = new content, PATCH =
corrections). `0.x` signals pre-first-release: structure exists, content is being
built.

## Book versions

Books were **initialized at 0.1.0**; a book moves to `0.2.0` when its first
content lands. Per-book status lives in [`BOOK_STATUS.md`](BOOK_STATUS.md).

| # | Book | Version | Stage |
| --- | --- | --- | --- |
| 1 | [Engineering Mastery](docs/books/01-engineering-mastery/index.md) | 0.8.0 | Drafting (Module 1; Module 2 Lessons 1–6) |
| 2 | [Interview Companion](docs/books/02-interview-companion/index.md) | 0.7.0 | Derived companions for Module 1 and Module 2 Lessons 1–6 |
| 3 | [Production Playbook](docs/books/03-production-playbook/index.md) | 0.1.0 | Scaffold (TOC only) |

## Release history

Reader-facing details of each release are in [`CHANGELOG.md`](CHANGELOG.md); the
forward plan is in [`ROADMAP.md`](ROADMAP.md).

| Version | Date | Summary |
| --- | --- | --- |
| 0.9.0 | 2026-09-25 | Added Module 2 Lesson 6 (EXPLAIN and physical plan reading) to Book 1 and its derived Interview Companion chapter; added 3 glossary terms (AQEShuffleRead, FileScan, SortAggregate). |
| 0.8.0 | 2026-09-07 | Added Module 2 Lesson 5 (partitions, memory, dynamic allocation, and production debugging) to Book 1 and its derived Interview Companion chapter; added 5 glossary terms (Dynamic allocation, Execution memory, Storage memory, Unified memory model, YARN). |
| 0.7.0 | 2026-08-10 | Added Module 2 Lesson 3 (Spark SQL execution and Catalyst) to Book 1 and its derived Interview Companion chapter; renumbered the joins lesson to Module 2 Lesson 4; added 3 glossary terms (Analyzer, column pruning, predicate pushdown). |
| 0.6.0 | 2026-08-10 | Added the Spark joins and shuffle deep dive (now Module 2 Lesson 4) to Book 1 and its derived Interview Companion chapter; added 7 glossary terms (Broadcast nested loop join, Exchange, External shuffle service, Salting, Shuffled hash join, Sort merge join, Spill). |
| 0.5.0 | 2026-07-31 | Added Module 2 Lesson 2 (RDD execution engine internals) to Book 1 and its derived Interview Companion chapter; added 9 glossary terms (BlockManager, checkpointing, compute, data locality, partitioner, preferred locations, ResultStage, ShuffleMapStage, storage level). |
| 0.4.0 | 2026-07-22 | Consolidated the two interview books into a single derived Interview Companion (Book 2); generated companion chapters for Modules 1–2 ([ADR-0004](docs/adr/0004-consolidate-interview-companion.md)). |
| 0.3.0 | 2026-07-21 | Integrated Module 2 Lesson 1 (Evolution of Spark APIs) into Book 1; added 12 glossary terms. |
| 0.2.0 | 2026-07-17 | Integrated Module 1 (Spark Architecture & Execution Fundamentals, 12 lessons) into Book 1; seeded the glossary. |
| 0.1.0 | 2026-07-10 | Repository initialized: documentation system, four-book architecture, authoring standards, templates, and tracking files. |
