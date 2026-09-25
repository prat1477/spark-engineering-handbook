# Naming Conventions

Consistent names make the handbook navigable, searchable, and safe to refactor.
When in doubt, optimize for a stable, human-readable, lowercase slug.

## General rules

- Use **lowercase `kebab-case`** for all files and folders: words separated by
  single hyphens, no spaces, no underscores, no camelCase.
- Use only `a–z`, `0–9`, and `-`. No punctuation, accents, or emoji in paths.
- Names describe **content, not format** (`shuffle-tuning.md`, not
  `page3.md`).
- Prefer nouns/noun-phrases for pages (`join-strategies.md`) and imperative or
  gerund phrasing for how-to pages (`configuring-dynamic-allocation.md`).
- Keep names short but unambiguous; avoid abbreviations unless they are in the
  [glossary](../docs/90-reference/glossary.md).

## Content structure and numbering

The handbook is organized into three **books** under `docs/books/`, plus shared
reference material. Book folders carry a two-digit numeric prefix
(see [ADR-0002](../docs/adr/0002-four-book-architecture.md) and
[ADR-0004](../docs/adr/0004-consolidate-interview-companion.md)):

```text
docs/books/01-engineering-mastery/
docs/books/02-interview-companion/     # derived view of Book 1
docs/books/03-production-playbook/
docs/90-reference/                  # shared glossary + quick references
docs/adr/                           # decision records
```

Numbering rules:

- **Books** are numbered `01`, `02`, … in intended reading order.
- **Parts** within a book use roman numerals in the book's table of contents
  (`Part I`, `Part II`, …); shared reference sections use tens (`90-reference`)
  so new shared sections can slot in without renumbering
  (see [ADR-0001](../docs/adr/0001-use-numbered-sections-and-madr.md)).
- **Chapters** are numbered continuously within a book (`1…N`); **sections** use
  `chapter.section` (e.g. `5.2`) in the table of contents.
- **Chapter page files are NOT prefixed with the chapter number** — ordering
  lives in the book `index.md` and the publishing `nav`, which keeps page slugs
  stable when chapters are reordered.

### Modules and lessons

Content is authored as **modules of lessons** within a book
(see [ADR-0003](../docs/adr/0003-module-lesson-content-model.md)):

```text
docs/books/01-engineering-mastery/module-01-spark-architecture/
  index.md                 # module overview + lesson index
  01-why-spark.md          # lesson (numbered)
  02-hadoop-vs-spark.md
  ...
```

- Module folders: `module-NN-slug/` with a two-digit number.
- **Lesson files ARE numbered** (`NN-lesson-slug.md`) because lessons have a
  strong inherent order and rarely move — a deliberate exception to the unnumbered
  rule for chapter files.
- Each module `index.md` maps its lessons to the book's chapter map.

## File roles

| File | Purpose |
| --- | --- |
| `index.md` | Landing page for a folder/section. Every content folder has one. |
| `<topic>.md` | A single content page. |
| `NNNN-title.md` | An ADR (four-digit, zero-padded, sequential). |

## Anchors / heading slugs

- Headings generate anchors by lowercasing, trimming, and replacing spaces with
  hyphens (GitHub-style).
- **Never rename a heading that is linked from elsewhere** without updating the
  links (or adding a redirect note). Anchors are part of the public contract.
- Keep headings unique within a page to avoid `-1` suffix collisions.

## Assets

- Diagram sources: `assets/diagrams/src/<section>/<name>.mmd|.drawio`.
- Diagram exports: `assets/diagrams/exports/<section>/<name>.svg`.
- Images: `assets/images/<section>/<descriptive-name>.png`.
- The **source file and its export share the same base name.** See
  [assets-organization.md](assets-organization.md).

## Branches & commits

- Branches: `type/short-slug`, e.g. `content/shuffle-tuning`,
  `fix/broken-glossary-link`, `system/add-diagram-standard`.
- Commits: imperative mood, scoped, e.g. `content: add shuffle tuning page`.
  See [CONTRIBUTING.md](../CONTRIBUTING.md#commits).

## Dates

- All dates are ISO 8601: `YYYY-MM-DD`.

## Reserved / special names

- `README.md` — GitHub-facing folder explainer (root and tooling folders).
- `index.md` — handbook-facing section landing page (inside `docs/`).
- Keep these distinct: `README.md` explains the folder to contributors;
  `index.md` is published content for readers.
