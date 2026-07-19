# Roadmap

The detailed forward plan for the handbook. Progress is tracked in
[`BOOK_STATUS.md`](BOOK_STATUS.md); released changes are in
[`CHANGELOG.md`](CHANGELOG.md); versions in [`VERSION.md`](VERSION.md).

> [!NOTE]
> This is a living plan of intent, not a commitment. Items move between horizons
> as priorities change.

## Vision

A trustworthy, versioned Spark handbook that is **instantly searchable and can be
queried in natural language** — an "ask anything, get an accurate, cited answer"
knowledge base, delivered as four books plus a retrieval layer on top of them.

## Guiding principles

- **Retrieval-first authoring.** Every page is a small, single-topic chunk with
  rich front matter so it retrieves cleanly.
- **Single source of truth.** One canonical home per fact; the
  [glossary](docs/90-reference/glossary.md) is the authoritative fact layer.
- **Incremental and reversible.** Ship in small, linkable units; never break the
  cross-reference graph.
- **Grounded answers only.** Any future Q&A must cite the chunk it answered from.

## Workstreams

Four workstreams run in parallel. Horizons below pull specific items from each.

| ID | Workstream | Goal |
| --- | --- | --- |
| A | Content integration | Fill the four books with lessons/chapters. |
| B | Retrieval & RAG enablement | Make everything instantly findable and answerable. |
| C | Tooling & automation | Keep quality and the link graph healthy automatically. |
| D | Publishing & distribution | Ship a versioned, searchable site. |

## Horizons

### Now (toward 0.3.0)

- **A:** Integrate the next 2–3 modules into Book 1; keep the module→chapter map current.
- **B (R1): ✅ Done —** local full-text search via MkDocs Material (`make serve`).
- **C: ✅ Done —** CI runs markdownlint + link/anchor checking + strict build on
  every PR ([`docs-ci.yml`](.github/workflows/docs-ci.yml),
  [`scripts/check_links.py`](scripts/check_links.py)).

### Next (0.3.0 → 0.6.0)

- **A:** Begin Books 2–4 by condensing integrated Book 1 modules.
- **B (R2):** Enrich front matter with retrieval keys (`id`, `keywords`, `aliases`).
- **B (R3):** Prototype an embedding index over lesson chunks + glossary.
- **D:** Publish the site with `mike` multi-version support.

### Later (toward 1.0.0)

- **A:** Substantially complete all four books.
- **B (R4):** Ship a grounded, cited natural-language Q&A interface with an
  evaluation harness.
- **C:** Automated freshness checks (stale `updated` dates, orphan pages).

---

## Workstream A — Content integration

### Module ingestion pipeline (repeatable)

For each incoming module (per [ADR-0003](docs/adr/0003-module-lesson-content-model.md)):

1. Create `module-NN-slug/` in the owning book with an `index.md`.
2. Split source into one numbered lesson file per topic.
3. Apply the [authoring standards](standards/authoring-style-guide.md) (voice,
   notes, code, terminology).
4. Add every new term to the [glossary](docs/90-reference/glossary.md); link first
   mentions.
5. Map each lesson to the book's chapter map.
6. Update [`BOOK_STATUS.md`](BOOK_STATUS.md), [`VERSION.md`](VERSION.md), and
   [`CHANGELOG.md`](CHANGELOG.md).

### Per-book targets

- **Book 1 — Engineering Mastery:** primary focus; ingest modules until the
  chapter map is covered.
- **Books 2 & 4:** derive from integrated Book 1 content (revision + cheat cards).
- **Book 3 — Production Playbook:** author runbooks as operational needs surface.

## Workstream B — Retrieval & RAG enablement

The core of "read it instantly, ask anything." Delivered in four phases.

### Phase R1 — Keyword search (quick win) ✅ Done

- Enabled and built MkDocs Material search; pinned tooling in `requirements.txt`
  and completed the `mkdocs.yml` nav so every page is indexed.
- Acceptance met: `make serve` returns relevant pages for keyword queries
  (verified: 240 indexed sections across the four books + glossary).

### Phase R2 — Metadata enrichment

- Extend the front-matter standard with retrieval keys:
  - `id:` — stable citation id per chunk.
  - `keywords:` / `aliases:` — synonyms and acronyms (e.g. `AQE`).
  - `canonical:` — for condensed books, a link to the source chunk.
- Update [markdown-standards](standards/markdown-standards.md) and the templates.
- Acceptance: every content page carries a durable `id` and searchable synonyms.

### Phase R3 — Embedding index (true RAG)

- **Chunking:** one chunk per lesson/section; carry front-matter metadata into
  each chunk record.
- **Index:** generate embeddings → vector store; rebuild on change.
- **Fact layer:** index glossary terms separately as high-precision definitions.
- **Retrieval:** hybrid (keyword + vector) with metadata filters
  (`audience`, `tags`, book).
- Acceptance: top-k retrieval returns the correct chunk for a set of sample
  questions.

### Phase R4 — Grounded Q&A + evaluation

- A query interface that answers in natural language and **cites the chunk(s)**.
- **Golden question set** with expected sources; measure retrieval precision and
  answer accuracy; block regressions.
- Acceptance: answers are correct and cite a real page for the golden set.

### Chunking & metadata schema (design reference)

Each retrievable chunk should expose: `id`, `title`, `book`, `module`,
`tags`, `keywords`, `audience`, `updated`, `path`, and body text. This mirrors the
existing front matter, so most of the schema already exists.

## Workstream C — Tooling & automation

- **CI checks: ✅ Done —** markdownlint, relative-link + anchor validation, and a
  strict MkDocs build run on every PR ([`docs-ci.yml`](.github/workflows/docs-ci.yml)).
- **Scripts: ✅ Done —** [`scripts/check_links.py`](scripts/check_links.py)
  formalizes the link/anchor checks used during authoring; `make` wraps them.
- **Pre-commit hooks:** lint and front-matter validation before commit _(next)_.
- **Scaffolding:** a helper to generate a new module + lesson pages _(next)_.
- **Freshness:** flag pages whose `updated` date is stale or that are orphaned
  (no inbound links) _(next)_.

## Workstream D — Publishing & distribution

- Build with `mkdocs-material`; enable versioned publishing via `mike`.
- Wire the site build into CI and host it.
- Add "edit this page" and per-page metadata to the theme.

---

## Pending lessons

The backlog of unwritten lessons is the set of chapters in each book's table of
contents; prioritized selections are pulled into **Now**.

| Book | Pending | Table of contents |
| --- | --- | --- |
| 1 — Engineering Mastery | Remaining chapters (Module 1 integrated) | [TOC](docs/books/01-engineering-mastery/index.md) |
| 2 — Interview Revision Guide | 19 chapters | [TOC](docs/books/02-interview-revision-guide/index.md) |
| 3 — Production Playbook | 25 chapters | [TOC](docs/books/03-production-playbook/index.md) |
| 4 — Interview Cheat Sheet | 14 sections | [TOC](docs/books/04-interview-cheat-sheet/index.md) |

## Milestones

| Milestone | Target version | Definition of done |
| --- | --- | --- |
| Search + CI live | 0.3.0 | Keyword search works; CI lints and checks links on every PR; 2–3 more modules integrated. |
| Retrieval metadata + index prototype | 0.6.0 | Front matter carries `id`/`keywords`; embedding index answers sample questions; site published with `mike`. |
| Full handbook + grounded Q&A | 1.0.0 | All four books substantially complete; cited natural-language Q&A passes the golden-question evaluation. |

## Risks and mitigations

- **Content lags retrieval** — a search box over empty books. _Mitigation:_ keep
  Workstream A ahead of B; R1 is cheap and waits for content.
- **Link-graph rot as volume grows.** _Mitigation:_ Workstream C automates link
  and anchor checks.
- **Ungrounded answers in R4.** _Mitigation:_ require citations and gate on the
  evaluation harness.
