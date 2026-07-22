# Changelog

All notable changes to the Spark Engineering Handbook are documented here.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/) adapted
for documentation. See [changelog strategy](standards/changelog-strategy.md) and
[versioning strategy](standards/versioning-strategy.md).

## [Unreleased]

### Added

- **Chapter style guide.** Added [`STYLE_GUIDE.md`](STYLE_GUIDE.md), the canonical
  chapter-structure contract: fixed section order and heading hierarchy, one
  `Production Insight` and one `Interview Insight` callout per major section,
  mandatory `Revision notes` / `Exercises` / `Thought experiments` closing
  sections, Mermaid-first diagrams, a copy-paste skeleton, and a reusable
  generation prompt. Wired into the [README](README.md),
  [CONTRIBUTING](CONTRIBUTING.md), and the [standards index](standards/README.md).
- **Module 2 — Spark APIs and Query Execution Internals** started in
  [Book 1](docs/books/01-engineering-mastery/module-02-apis-and-execution-internals/index.md):
  Lesson 1, [Evolution of Spark APIs](docs/books/01-engineering-mastery/module-02-apis-and-execution-internals/01-evolution-of-spark-apis.md),
  authored as a long-form, first-principles chapter for senior/staff engineers —
  RDD → DataFrame → Dataset, the full Catalyst/QueryExecution pipeline, physical
  planning and `SparkPlan.doExecute()`, `InternalRow`/`UnsafeRow` and whole-stage
  codegen, encoders, shuffle/skew/AQE, a production section (lakehouse, Delta,
  Iceberg, Databricks, EMR), leveled interview questions, and source-code
  references pinned to Spark 3.5.1.
- Expanded the [glossary](docs/90-reference/glossary.md) with 18 terms introduced
  by Module 2: Adaptive Query Execution (AQE), Broadcast join, Bucketing, Data
  skew, Dataset, Encoder, InternalRow, Lineage, Logical plan, Narrow dependency,
  Physical plan, Query execution, RDD, Shuffle, Tungsten, UnsafeRow, Whole-stage
  code generation, and Wide dependency.
- **Full-text search (RAG roadmap R1).** Pinned docs tooling in
  [`requirements.txt`](requirements.txt) and completed the
  [`mkdocs.yml`](mkdocs.yml) navigation so `make serve` / a strict build produce
  an offline search index over every book, lesson, and glossary term.
- **CI link checking (Workstream C).** Added
  [`scripts/check_links.py`](scripts/check_links.py) to validate internal links
  and heading anchors, and a [Docs CI workflow](.github/workflows/docs-ci.yml)
  that runs markdownlint, the link/anchor check, and a strict MkDocs build on
  every PR.
- [`Makefile`](Makefile) with `install`, `serve`, `build`, `lint`,
  `check-links`, and `check` targets that mirror CI.
- **Module 1 — Spark Architecture and Execution Fundamentals** integrated into
  [Book 1](docs/books/01-engineering-mastery/module-01-spark-architecture/index.md):
  12 lessons covering why Spark, Hadoop vs. Spark, driver/executors/worker nodes,
  SparkSession vs. SparkContext, lazy evaluation, DataFrames, jobs/stages/tasks,
  the DAG and task schedulers, end-to-end execution, the Spark UI, and partitions.
- Seeded the [glossary](docs/90-reference/glossary.md) with 16 core terms
  introduced by Module 1.
- Modules-of-lessons content model, recorded in
  [ADR-0003](docs/adr/0003-module-lesson-content-model.md) and the
  [naming conventions](standards/naming-conventions.md).
- Repository tracking files: [`VERSION.md`](VERSION.md) (single source of truth
  for the current version), [`ROADMAP.md`](ROADMAP.md) (forward plan, pending
  lessons, future improvements), and [`BOOK_STATUS.md`](BOOK_STATUS.md)
  (per-book progress, lessons integrated/pending, refactoring history).
- Initialized all four books at version 0.1.0 (scaffold — TOC only).
- Book-specific chapter templates (headings and placeholders only):
  [Engineering Mastery](templates/chapter-engineering-mastery.md),
  [Interview Guide](templates/chapter-interview-guide.md),
  [Production Playbook](templates/chapter-production-playbook.md), and
  [Cheat Sheet](templates/section-cheat-sheet.md), each encoding its book's voice
  and structure and the Phase 3 semantic note types.
- [Authoring standards](standards/authoring-style-guide.md): the editorial rulebook
  for every update — writing style, tone, terminology, code/table/callout
  formatting, the three semantic note types (Performance note, Interview Insight,
  Production Insight), source-code reference formatting, and an authoring checklist.
- Four-book architecture under [`docs/books/`](docs/books/index.md) with
  complete, placeholder-only tables of contents:
  [Engineering Mastery](docs/books/01-engineering-mastery/index.md),
  [Interview Revision Guide](docs/books/02-interview-revision-guide/index.md),
  [Production Playbook](docs/books/03-production-playbook/index.md), and
  [Interview Cheat Sheet](docs/books/04-interview-cheat-sheet/index.md).
- [Books map](docs/books/index.md) with canonical ownership, cross-book
  dependencies, and global learning order.
- [ADR-0002](docs/adr/0002-four-book-architecture.md) recording the four-book
  architecture decision.

### Changed

- Standardized the two required per-section callout labels to `Production Insight`
  and `Interview Insight` (previously `Production note` / `Interview tip`) across
  the [authoring standards](standards/authoring-style-guide.md),
  [Markdown standards](standards/markdown-standards.md), the chapter
  [templates](templates/README.md), and Module 2, so all content matches
  [`STYLE_GUIDE.md`](STYLE_GUIDE.md). `Performance note` is unchanged. Also renamed
  Module 2's closing sections to `Revision notes` and `Exercises`.
- Reworked [`docs/index.md`](docs/index.md), [`README.md`](README.md),
  [naming conventions](standards/naming-conventions.md), and `mkdocs.yml` to
  present the four books.
- Linked the new authoring standards from [`CONTRIBUTING.md`](CONTRIBUTING.md),
  the [Markdown standards](standards/markdown-standards.md), the standards index,
  and the PR template.
- [Versioning strategy](standards/versioning-strategy.md) now points to
  [`VERSION.md`](VERSION.md) as the current-version source of truth.
- Expanded [`ROADMAP.md`](ROADMAP.md) into a detailed, phased plan across four
  workstreams (content, retrieval & RAG enablement, tooling, publishing) with
  milestones, a chunking/metadata schema, and risks.

### Removed

- Phase 1 generic section scaffolds (`00-foundations` … `50-patterns`),
  superseded by the four-book structure.

## [0.1.0] - 2026-07-09

Phase 1 — the documentation **system**, with no Spark educational content yet.

### Added

- Repository structure: numbered `docs/` sections, `standards/`, `templates/`,
  and `assets/`.
- Documentation standards: naming, Markdown, diagrams, versioning, changelog,
  cross-references, glossary, and assets organization.
- Contribution workflow: [`README.md`](README.md), [`CONTRIBUTING.md`](CONTRIBUTING.md),
  PR/issue templates, and `CODEOWNERS`.
- Scaffolding: section landing pages, a living [glossary](docs/90-reference/glossary.md),
  and the [ADR log](docs/adr/index.md) with [ADR-0001](docs/adr/0001-use-numbered-sections-and-madr.md).
- Tooling config: `.editorconfig`, `.markdownlint.jsonc`, `.gitignore`, and a
  future-publishing `mkdocs.yml`.
- Reusable [templates](templates/) for pages, ADRs, changelog entries, and
  diagram folders.

[Unreleased]: https://example.com/compare/v0.1.0...HEAD
[0.1.0]: https://example.com/releases/tag/v0.1.0
