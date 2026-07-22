# Spark Engineering Handbook

A long-term, versioned **handbook for engineering with Apache Spark** — designed
to grow, be refactored, and stay trustworthy over many months of incremental
contributions.

> **Phase 2 status.** The documentation **system** (Phase 1) and the full
> **architecture** — four books with complete tables of contents (Phase 2) — are
> in place. The tables of contents are placeholders; Spark educational content is
> written in later phases.

## The four books

The handbook is delivered as four complementary books with single, non-overlapping
ownership so no chapter is duplicated (see the [books map](docs/books/index.md)):

| # | Book | Purpose |
| --- | --- | --- |
| 1 | [Engineering Mastery](docs/books/01-engineering-mastery/index.md) | Learn Spark deeply, end to end. |
| 2 | [Interview Revision Guide](docs/books/02-interview-revision-guide/index.md) | Revise and practice for interviews. |
| 3 | [Production Playbook](docs/books/03-production-playbook/index.md) | Run Spark reliably in production. |
| 4 | [Interview Cheat Sheet](docs/books/04-interview-cheat-sheet/index.md) | Recall fast under pressure. |

## What's inside

| Path | Purpose |
| --- | --- |
| [`docs/`](docs/) | The handbook content. Start at [`docs/index.md`](docs/index.md). |
| [`docs/books/`](docs/books/index.md) | The four books and their tables of contents. |
| [`docs/90-reference/glossary.md`](docs/90-reference/glossary.md) | Single-source glossary of terms. |
| [`docs/adr/`](docs/adr/index.md) | Architecture Decision Records (the "why"). |
| [`STYLE_GUIDE.md`](STYLE_GUIDE.md) | The chapter structure every lesson follows. |
| [`standards/`](standards/) | The rules that keep the handbook maintainable. |
| [`templates/`](templates/) | Copy-me starting points for pages, ADRs, etc. |
| [`assets/`](assets/) | Diagrams, images, screenshots, and downloads. |
| [`VERSION.md`](VERSION.md) | Current handbook and per-book versions. |
| [`BOOK_STATUS.md`](BOOK_STATUS.md) | Per-book progress: chapters, lessons, refactoring history. |
| [`ROADMAP.md`](ROADMAP.md) | Forward plan, pending lessons, future improvements. |
| [`CHANGELOG.md`](CHANGELOG.md) | What changed between versions. |
| [`CONTRIBUTING.md`](CONTRIBUTING.md) | How to make changes. |

## Repository structure

```text
spark-engineering-handbook/
├── README.md                  # You are here
├── CONTRIBUTING.md            # How to contribute
├── CHANGELOG.md               # Keep a Changelog history
├── VERSION.md                 # Current handbook + per-book versions
├── BOOK_STATUS.md             # Per-book progress and refactoring history
├── ROADMAP.md                 # Forward plan and pending lessons
├── STYLE_GUIDE.md             # Chapter structure contract for every lesson
├── LICENSE                    # CC BY 4.0 (docs) + MIT (snippets)
├── mkdocs.yml                 # Site + search config (Material for MkDocs)
├── requirements.txt           # Docs tooling (mkdocs-material, mike)
├── Makefile                   # make serve / lint / check-links / check
├── scripts/                   # Repo automation
│   └── check_links.py         # Internal link + anchor checker (used by CI)
├── .editorconfig              # Cross-editor formatting
├── .markdownlint.jsonc        # Markdown lint rules
├── .gitignore
├── .github/                   # PR/issue templates, CODEOWNERS, CI workflows
├── docs/                      # HANDBOOK CONTENT
│   ├── index.md               # Home / reading map
│   ├── books/                 # THE FOUR BOOKS (tables of contents)
│   │   ├── index.md           # Books map: ownership, deps, learning order
│   │   ├── 01-engineering-mastery/
│   │   ├── 02-interview-revision-guide/
│   │   ├── 03-production-playbook/
│   │   └── 04-interview-cheat-sheet/
│   ├── 90-reference/          # Shared glossary + quick references
│   └── adr/                   # Architecture Decision Records
├── standards/                 # THE DOCUMENTATION SYSTEM
│   ├── naming-conventions.md
│   ├── markdown-standards.md
│   ├── diagram-standards.md
│   ├── versioning-strategy.md
│   ├── changelog-strategy.md
│   ├── cross-reference-strategy.md
│   ├── glossary-guide.md
│   └── assets-organization.md
├── templates/                 # Copy-me scaffolds
└── assets/                    # Media
    ├── diagrams/{src,exports}/
    ├── images/
    ├── screenshots/
    └── downloads/
```

## Design goals

This layout is built to support the handbook's long life:

- **Incremental updates** — small, focused pages and a numbered structure with
  insertion gaps ([naming conventions](standards/naming-conventions.md)).
- **Cross-references** — relative, anchor-based links that survive refactors
  ([cross-reference strategy](standards/cross-reference-strategy.md)).
- **Versioning** — SemVer for docs, Git tags, and future `mike` multi-version
  publishing ([versioning strategy](standards/versioning-strategy.md)).
- **Changelogs** — a curated [`CHANGELOG.md`](CHANGELOG.md) in Keep a Changelog
  format ([changelog strategy](standards/changelog-strategy.md)).
- **Diagrams** — Mermaid-first, sources committed alongside exports
  ([diagram standards](standards/diagram-standards.md)).
- **Searchability** — consistent front matter, tags, and a single glossary;
  `make serve` gives instant offline full-text search over every page.
- **Publishing** — [`mkdocs.yml`](mkdocs.yml) renders the searchable site;
  [Docs CI](.github/workflows/docs-ci.yml) builds it strictly on every PR.
- **Refactoring** — define-once/link-many and stable slugs keep changes safe.

## Quick start (for contributors)

1. Read [`CONTRIBUTING.md`](CONTRIBUTING.md) and the [`standards/`](standards/).
2. Copy [`templates/page.md`](templates/page.md) into the right `docs/` section.
3. Write, link terms to the [glossary](docs/90-reference/glossary.md), add a
   [`CHANGELOG.md`](CHANGELOG.md) bullet.
4. Run `make check`, then open a PR.

## Preview with search

```bash
make install   # once: installs mkdocs-material into your environment
make serve     # live preview + full-text search at http://127.0.0.1:8000
```

Type in the search box (top of the page) to jump to any heading across all four
books and the glossary. The same index ships with the published site.

## Quality checks

```bash
make lint          # markdownlint over all Markdown
make check-links   # validate internal links + heading anchors
make check         # everything CI runs: lint + links + strict build
```

## License

Documentation is licensed under [CC BY 4.0](LICENSE); embedded code snippets are
additionally available under the MIT License.
