# Changelog

All notable changes to the Spark Engineering Handbook are documented here.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/) adapted
for documentation. See [changelog strategy](standards/changelog-strategy.md) and
[versioning strategy](standards/versioning-strategy.md).

## [Unreleased]

### Added

- **Module 2 Lesson 6 — EXPLAIN and physical plan reading** added to
  [Book 1](docs/books/01-engineering-mastery/module-02-apis-and-execution-internals/06-explain-and-physical-plan-reading.md):
  a Java DataFrame-oriented capstone on reading `explain()` / `explain(true)` /
  `explain("formatted")` output. Covers parsed vs. analyzed vs. optimized vs.
  physical plans; `FileScan`/`BatchScan` (`ReadSchema`, `PushedFilters`) without
  conflating pushdown with row-group pruning; `Exchange` as redistribution;
  SMJ/BHJ/SHJ plan patterns; partial+final aggregation; `Sort`; `BatchEvalPython`;
  `AdaptiveSparkPlan`/`AQEShuffleRead` and why `shuffle.partitions=2000` is not a
  final task count; pairing operators with Spark UI metrics; a production
  checklist; an end-to-end SMJ walkthrough; and four interview scenarios. Its
  derived
  [Interview Companion chapter](docs/books/02-interview-companion/module-02-apis-and-execution-internals/06-explain-and-physical-plan-reading.md)
  was generated alongside it. Handbook → 0.9.0.
- Expanded the [glossary](docs/90-reference/glossary.md) with 3 terms introduced by
  Module 2 Lesson 6: AQEShuffleRead, FileScan, and SortAggregate.
- **Module 2 Lesson 5 — Partitions, memory, dynamic allocation, and production
  debugging** added to
  [Book 1](docs/books/01-engineering-mastery/module-02-apis-and-execution-internals/05-partitions-memory-dynamic-allocation-and-production-debugging.md):
  a production capstone distinguishing scan partitions, shuffle partitions, and
  Parquet row groups; connecting task concurrency to executor memory; separating
  shuffle from spill; defining AQE's limits for join and aggregation skew; and
  tracing dynamic-allocation requests through YARN queue, node-fit, and physical
  cluster constraints. Includes the 19-node shared EMR/Iceberg context, six
  production scenarios, 15 rapid-fire interview questions with strong answers and
  interviewer intent, a reusable diagnosis decision tree, and quick-reference
  production checklist. Its derived
  [Interview Companion chapter](docs/books/02-interview-companion/module-02-apis-and-execution-internals/05-partitions-memory-dynamic-allocation-and-production-debugging.md)
  was generated alongside it. Handbook → 0.8.0.
- Expanded the [glossary](docs/90-reference/glossary.md) with 5 terms introduced by
  Module 2 Lesson 5: Dynamic allocation, Execution memory, Storage memory, Unified
  memory model, and YARN.
- **Module 2 Lesson 3 — Spark SQL execution and Catalyst** added to
  [Book 1](docs/books/01-engineering-mastery/module-02-apis-and-execution-internals/03-spark-sql-execution-and-catalyst.md):
  the execution-foundation chapter that precedes the joins lesson — the DataFrame
  API to logical plan, the analyzer (unresolved vs. resolved plans), Catalyst's
  logical optimizations (predicate pushdown, column pruning, constant folding,
  filter combining), physical planning and why distribution requirements insert an
  `Exchange`, shuffle mechanics, stages and tasks, execution inside executors,
  whole-stage code generation, Tungsten, UnsafeRow, and a full end-to-end Iceberg
  trace. Includes explicit correction of the common "codegen creates Java objects
  that Tungsten replaces with UnsafeRow" myth, a `shuffle_*` / `rdd_*` / `temp_*`
  BlockManager disk-attribution guide, ASCII diagrams, per-section interview
  takeaways, 18 interview questions with model answers and what each tests, five
  production scenarios, and a production debugging checklist. Its derived
  [Interview Companion chapter](docs/books/02-interview-companion/module-02-apis-and-execution-internals/03-spark-sql-execution-and-catalyst.md)
  was generated alongside it. Handbook → 0.7.0.
- Expanded the [glossary](docs/90-reference/glossary.md) with 3 terms introduced by
  Module 2 Lesson 3: Analyzer, Column pruning, and Predicate pushdown.
- **Module 2 Lesson 4 — Spark joins and shuffle deep dive** added to
  [Book 1](docs/books/01-engineering-mastery/module-02-apis-and-execution-internals/04-spark-joins-and-shuffle-deep-dive.md):
  a production- and interview-focused chapter on why joins shuffle, the four join
  strategies (Broadcast Hash Join and Sort Merge Join in depth, Shuffled Hash Join
  and Broadcast Nested Loop Join at moderate depth), how Catalyst selects a strategy
  and how AQE rewrites it at runtime (SMJ→BHJ, coalescing, skew split), join skew
  and salting, join optimization, and systematic Spark UI / local-disk diagnosis
  (attributing footprint to shuffle vs. cache vs. checkpoint vs. spill). Includes
  the DataFrame→…→Executor execution chain throughout, comparison tables, ASCII
  diagrams, per-section interview takeaways, a top-15 interview Q&A, five production
  debugging scenarios, and grounding in a real 19-node EMR/Iceberg cluster. Its
  derived
  [Interview Companion chapter](docs/books/02-interview-companion/module-02-apis-and-execution-internals/04-spark-joins-and-shuffle-deep-dive.md)
  was generated alongside it. Handbook → 0.6.0.
- Expanded the [glossary](docs/90-reference/glossary.md) with 7 terms introduced by
  the joins lesson: Broadcast nested loop join, Exchange, External shuffle service,
  Salting, Shuffled hash join, Sort merge join, and Spill.
- **Module 2 Lesson 2 — RDD execution engine internals** added to
  [Book 1](docs/books/01-engineering-mastery/module-02-apis-and-execution-internals/02-rdd-execution-engine-internals.md):
  a long-form, first-principles chapter on how Spark executes a query *after*
  Catalyst — RDD internals and the five properties, partition creation and sizing
  (Parquet/Delta/Kafka/AQE coalescing), narrow vs. wide dependencies, lineage and
  fault tolerance (cache vs. `checkpoint` vs. `localCheckpoint`), `compute()` and
  recursive iterator execution, the iterator/pipelining and vectorized model, data
  locality and the BlockManager, and DAG-scheduler stage creation — with ASCII
  diagrams, production examples, 10 senior interview questions, and source-code
  references pinned to Spark 3.5.1. Its derived
  [Interview Companion chapter](docs/books/02-interview-companion/module-02-apis-and-execution-internals/02-rdd-execution-engine-internals.md)
  was generated alongside it. Handbook → 0.5.0.
- Expanded the [glossary](docs/90-reference/glossary.md) with 9 terms introduced by
  Module 2 Lesson 2: BlockManager, Checkpointing, `compute()`, Data locality,
  Partitioner, Preferred locations, ResultStage, ShuffleMapStage, and Storage
  level.
- **Interview Companion (Book 2), derived from Engineering Mastery.** Replaced the
  two interview books with a single
  [Interview Companion](docs/books/02-interview-companion/index.md): one compressed,
  12-section chapter per Mastery chapter (Definition, Why it exists, Must remember,
  Interview traps, FAQ, Spark UI clues, Performance/Production/Staff notes,
  30-second revision, ASCII diagram, Memory hooks). Generated for all 13 authored
  lessons (Module 1 ×12, Module 2 ×1). Recorded in
  [ADR-0004](docs/adr/0004-consolidate-interview-companion.md) with a
  [companion template](templates/chapter-interview-companion.md). Handbook → 0.4.0.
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
- Initialized the books at version 0.1.0 (scaffold — TOC only).
- Book-specific chapter templates (headings and placeholders only):
  [Engineering Mastery](templates/chapter-engineering-mastery.md),
  [Interview Companion](templates/chapter-interview-companion.md), and
  [Production Playbook](templates/chapter-production-playbook.md), each encoding its
  book's voice and structure and the semantic note types.
- [Authoring standards](standards/authoring-style-guide.md): the editorial rulebook
  for every update — writing style, tone, terminology, code/table/callout
  formatting, the three semantic note types (Performance note, Interview Insight,
  Production Insight), source-code reference formatting, and an authoring checklist.
- Book architecture under [`docs/books/`](docs/books/index.md) with tables of
  contents: [Engineering Mastery](docs/books/01-engineering-mastery/index.md),
  [Interview Companion](docs/books/02-interview-companion/index.md), and
  [Production Playbook](docs/books/03-production-playbook/index.md).
- [Books map](docs/books/index.md) with canonical ownership, cross-book
  dependencies, and global learning order.
- [ADR-0002](docs/adr/0002-four-book-architecture.md) recording the four-book
  architecture decision.

### Changed

- **Renumbered the Module 2 joins lesson from Lesson 3 to Lesson 4** in both books
  (`03-spark-joins-and-shuffle-deep-dive.md` → `04-…`) so the new execution-
  foundation chapter takes the Lesson 3 slot, which matches the intended learning
  order: plans and `Exchange` before join strategies. Updated the affected titles,
  cross-references, glossary deep-dive links, module and book indexes, and
  `mkdocs.yml` navigation.
- Standardized the two required per-section callout labels to `Production Insight`
  and `Interview Insight` (previously `Production note` / `Interview tip`) across
  the [authoring standards](standards/authoring-style-guide.md),
  [Markdown standards](standards/markdown-standards.md), the chapter
  [templates](templates/README.md), and Module 2, so all content matches
  [`STYLE_GUIDE.md`](STYLE_GUIDE.md). `Performance note` is unchanged. Also renamed
  Module 2's closing sections to `Revision notes` and `Exercises`.
- Reworked [`docs/index.md`](docs/index.md), [`README.md`](README.md),
  [naming conventions](standards/naming-conventions.md), and `mkdocs.yml` to
  present the three books.
- Linked the new authoring standards from [`CONTRIBUTING.md`](CONTRIBUTING.md),
  the [Markdown standards](standards/markdown-standards.md), the standards index,
  and the PR template.
- [Versioning strategy](standards/versioning-strategy.md) now points to
  [`VERSION.md`](VERSION.md) as the current-version source of truth.
- Expanded [`ROADMAP.md`](ROADMAP.md) into a detailed, phased plan across four
  workstreams (content, retrieval & RAG enablement, tooling, publishing) with
  milestones, a chunking/metadata schema, and risks.

### Removed

- The separate **Interview Revision Guide** (Book 2) and **Interview Cheat Sheet**
  (Book 4), plus their templates, consolidated into the derived
  [Interview Companion](docs/books/02-interview-companion/index.md)
  ([ADR-0004](docs/adr/0004-consolidate-interview-companion.md)).
- Phase 1 generic section scaffolds (`00-foundations` … `50-patterns`),
  superseded by the book structure.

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
