# Contributing to the Spark Engineering Handbook

Thank you for helping build a handbook that will serve engineers for years. This
guide explains the workflow; the detailed rules live in
[`standards/`](standards/). Read both before your first change.

## Ground rules

- The handbook favors **correctness, clarity, and maintainability** over volume.
- **Define once, link many.** Don't duplicate concepts or definitions; link to
  the canonical page or the [glossary](docs/90-reference/glossary.md).
- Small, focused PRs are easier to review and safer to revert than large ones.

## Before you start

1. Read the [chapter style guide](STYLE_GUIDE.md) — the structure every chapter
   follows — and the [authoring standards](standards/authoring-style-guide.md) —
   the style, tone, terminology, and formatting rules every update must follow —
   plus the [standards index](standards/README.md).
2. Skim recent [ADRs](docs/adr/index.md) so you follow existing decisions.
3. For anything large or structural, open an issue (or an ADR) to discuss first.

## Workflow

### 1. Branch

Use `type/short-slug` (see [naming conventions](standards/naming-conventions.md#branches--commits)):

```bash
git switch -c content/shuffle-tuning
```

Types: `content` (new page), `update`, `fix`, `system` (standards/tooling),
`diagram`.

### 2. Create or edit a page

- New chapter/section: copy the **book-specific template** from
  [`templates/`](templates/README.md) into the correct `docs/books/<book>/`
  folder with a kebab-case name (or [`templates/page.md`](templates/page.md) for
  generic reference pages).
- Fill in the [front matter](standards/markdown-standards.md#front-matter);
  set `created`/`updated` to today.
- Follow the [Markdown standards](standards/markdown-standards.md): one sentence
  per line, fenced code with language tags, sentence-case headings.
- Write to the [authoring standards](standards/authoring-style-guide.md): style,
  tone, terminology, and the correct [semantic note types](standards/authoring-style-guide.md#semantic-note-types).
- Follow the [chapter style guide](STYLE_GUIDE.md) for structure: the canonical
  section order, one `Production Insight` and one `Interview Insight` callout per
  major section, and closing `Revision notes`, `Exercises`, and `Thought
  experiments`.

### 3. Link things

- Link the first mention of any term to the
  [glossary](docs/90-reference/glossary.md); add the term there if it's missing
  ([glossary guide](standards/glossary-guide.md)).
- Use **relative links** and descriptive text
  ([cross-reference strategy](standards/cross-reference-strategy.md)).
- Add a `## See also` section to substantial pages.
- List the new page in its section's `index.md`.

### 4. Diagrams

- Prefer **inline Mermaid**. For file-based diagrams, commit the **source and
  the export** together ([diagram standards](standards/diagram-standards.md)).
- Store media under [`assets/`](assets/) mirroring the docs section
  ([assets organization](standards/assets-organization.md)).
- Every image needs meaningful alt text.

### 5. Update the changelog

Add a bullet under `## [Unreleased]` in [`CHANGELOG.md`](CHANGELOG.md), in the
right category ([changelog strategy](standards/changelog-strategy.md)). You can
paste from [`templates/changelog-entry.md`](templates/changelog-entry.md).

### 6. Preview and check locally

One-time setup for the site preview (search, navigation, diagrams):

```bash
make install        # pip install -r requirements.txt (use a virtualenv)
```

Everyday commands (these mirror what CI runs):

```bash
make serve          # live preview + full-text search at http://127.0.0.1:8000
make lint           # markdownlint over all Markdown
make check-links    # validate internal links + heading anchors
make check          # lint + check-links + strict build (run before every PR)
```

`make check-links` runs [`scripts/check_links.py`](scripts/check_links.py),
which validates every relative link and `#anchor` against the actual files and
headings (GitHub slug rules), skipping code blocks and external URLs.

### 7. Open a PR

- Fill in the [PR template](.github/PULL_REQUEST_TEMPLATE.md) and complete the
  checklist.
- [Docs CI](.github/workflows/docs-ci.yml) runs automatically: **lint**,
  **link & anchor check**, and a **strict site build**. All three must pass.
- Expect review from the relevant [code owners](.github/CODEOWNERS).

## Commits

- Imperative mood, scoped with a type prefix:

  ```text
  content: add shuffle tuning page
  fix: correct broken glossary link on join strategies
  system: add diagram standards
  ```

- Keep commits logically grouped; avoid mixing content and system changes.

## Writing style

- Present tense, active voice, second person ("you").
- Explain the *why*, not just the *how*; state applicable Spark versions when
  content is version-specific.
- Be precise with terminology — match the glossary.
- Prefer minimal, runnable code examples.

## Decisions (ADRs)

Record significant or hard-to-reverse choices as an
[ADR](docs/adr/index.md) using [`templates/adr.md`](templates/adr.md). This is
how future contributors learn why things are the way they are.

## Releases (maintainers)

1. Ensure `[Unreleased]` in the changelog is complete.
2. Rename it to the new `## [X.Y.Z] - YYYY-MM-DD` and add a fresh `[Unreleased]`.
3. Tag: `git tag -a vX.Y.Z -m "Handbook vX.Y.Z" && git push origin vX.Y.Z`.
4. (Future) Publish with `mike` — see
   [versioning strategy](standards/versioning-strategy.md).

## Questions

Open an issue using one of the [templates](.github/ISSUE_TEMPLATE/). Thanks for
contributing!
