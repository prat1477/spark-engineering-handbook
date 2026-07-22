# Markdown Standards

These rules keep pages consistent, diff-friendly, and portable between GitHub
and the published site. They are enforced (where possible) by
[`.markdownlint.jsonc`](../.markdownlint.jsonc).

## Page anatomy

Every content page has three parts, in order:

1. **YAML front matter** (metadata, see below).
2. A single **H1** matching the front-matter `title`.
3. **Body** content.

Start every new page from the [page template](../templates/page.md).

## Front matter

Required on every page under `docs/`:

```yaml
---
title: Human Readable Title
description: One-sentence summary used for search and previews.
status: draft | scaffold | living | stable | deprecated
audience: beginner | practitioner | operator | contributor | all
tags: [comma, separated, keywords]
owner: "@github-handle-or-team"
created: YYYY-MM-DD
updated: YYYY-MM-DD
---
```

- `status` communicates maturity. `scaffold` = placeholder; `draft` = in
  progress; `living` = continuously updated (e.g. glossary); `stable` = reviewed
  and current; `deprecated` = kept for history, points to a replacement.
- **Always bump `updated`** when you change a page.
- `tags` power search and cross-topic discovery — reuse existing tags where they
  fit.

## Headings

- Exactly **one H1** per page.
- Don't skip levels (H2 → H4). Nest logically.
- Keep headings short, unique, and stable (they become [anchors](naming-conventions.md#anchors--heading-slugs)).
- Use sentence case: `## Shuffle behavior`, not `## Shuffle Behavior`.

## Prose

- **One sentence per line.** This keeps diffs small and reviews precise. Lines
  are not hard-wrapped at a column; the renderer handles wrapping.
- Write in the present tense, active voice, second person ("you").
- Define acronyms on first use, then rely on the
  [glossary](../docs/90-reference/glossary.md).

## Lists

- Unordered lists use `-` (hyphen).
- Ordered lists use `1.` for every item (renderers auto-number; diffs stay clean
  when reordering).
- Nested items indent by two spaces.

## Code blocks

- Always **fenced** with triple backticks and a **language tag**:

  ````markdown
  ```python
  spark.read.parquet("s3://bucket/path")
  ```
  ````

- Never use indented code blocks.
- Use `text` or `console` for shell sessions/output, and prefix commands with
  `$` only when showing output alongside them.
- Keep snippets minimal and runnable; illustrative snippets are MIT-licensed
  (see [LICENSE](../LICENSE)).

## Callouts / admonitions

Use GitHub-flavored alerts, which also render in Material for MkDocs:

```markdown
> [!NOTE]
> Supplementary information.

> [!TIP]
> A recommended practice.

> [!WARNING]
> Something that can bite you.
```

Allowed types: `NOTE`, `TIP`, `IMPORTANT`, `WARNING`, `CAUTION`.

The handbook also defines three **semantic note types** — `Performance note`,
`Interview Insight`, and `Production Insight` — with a portable blockquote form. Use
them per the [authoring standards](authoring-style-guide.md#semantic-note-types).

## Tables

- Keep tables narrow; prefer them for reference data, not prose.
- Always include a header row and alignment row.

## Links

- Use **relative links** between pages and **descriptive link text** (never
  "click here"). Full rules in
  [cross-reference-strategy.md](cross-reference-strategy.md).

## Images & diagrams

- Reference exported assets with relative paths and **always provide alt text**.
- Diagrams follow [diagram-standards.md](diagram-standards.md).

## Line length & wrapping

- No enforced max line length for prose (one sentence per line handles this).
- Tables and code are exempt.

## Linting

Run before opening a PR:

```bash
npx markdownlint-cli2 "**/*.md"
```
