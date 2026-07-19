# Glossary Guide

The [glossary](../docs/90-reference/glossary.md) is the handbook's **single
source of truth for terminology**. This guide explains how it is structured and
how to add to and link from it.

## Why a single glossary

- Define each term **once**; link to it from everywhere else.
- Keeps definitions consistent as the handbook grows.
- Makes refactoring safe: content pages point at a stable anchor rather than
  repeating (and drifting) definitions.

## Structure

- One page: `docs/90-reference/glossary.md`, `status: living`.
- Terms are `###` (H3) headings, ordered **alphabetically**.
- Each entry follows this exact shape:

  ```markdown
  ### Term
  > One- to three-sentence definition.

  **See also:** [Related Term](#related-term) · [Deep dive](../books/01-engineering-mastery/index.md)
  ```

- The definition goes in a blockquote so it is visually distinct and easy to
  lift into tooltips/previews later.

## Adding a term

1. Confirm it isn't already defined (search the glossary).
2. Insert it in alphabetical order under `## Terms`.
3. Keep the definition short — deep explanation belongs on a content page that
   links back here.
4. Add `See also` links to related terms and the canonical deep-dive page.
5. Update the page's `updated` date.
6. Add a changelog bullet if the term is reader-significant.

## Linking to a term

From any page, link to the term's anchor with a relative path:

```markdown
A wide transformation triggers a [shuffle](../90-reference/glossary.md#shuffle).
```

- The anchor is the slugified heading (`Adaptive Query Execution` →
  `#adaptive-query-execution`).
- **First mention** of a term on a page should link to the glossary; later
  mentions need not.

## Naming & anchors

- Prefer the full canonical term as the heading (`Adaptive Query Execution`),
  and mention common abbreviations in the definition (`(AQE)`).
- If an abbreviation needs its own entry, make it a short pointer:

  ```markdown
  ### AQE
  > See [Adaptive Query Execution](#adaptive-query-execution).
  ```

- Never rename a term heading without updating inbound links (anchors are a
  [contract](cross-reference-strategy.md#anchors)).

## Maintenance

- The glossary is `living`: expect frequent small edits.
- Periodically audit for terms defined inline on pages that should be promoted
  here, and for orphaned terms no longer referenced.
