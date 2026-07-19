# Cross-Reference Strategy

Cross-references turn a pile of pages into a navigable handbook. They must stay
correct through months of refactoring, so the rules below favor **stable,
relative, checkable** links.

## Core rules

- **Always use relative links** between files in the repo:
  `[join strategies](../docs/books/01-engineering-mastery/index.md)`. Relative
  links work on GitHub, in the published site, and in local previews.
- **Never hard-code the site's absolute URL** or `https://github.com/...` blob
  links for internal content.
- **Link text is descriptive** — it names the target, never "here"/"this link".
- **Link to files, then anchors:** `path/to/page.md#section-anchor`.

## Anchors

- Anchors come from headings (GitHub slug rules: lowercase, spaces → hyphens,
  punctuation dropped). Example: `## Adaptive Query Execution` → `#adaptive-query-execution`.
- Treat linked anchors as a **contract**. Before renaming a heading, search for
  references to its anchor and update them in the same PR.

## Define-once, link-many

- **Terms:** define once in the [glossary](../docs/90-reference/glossary.md) and
  link to the term anchor instead of re-explaining. See
  [glossary-guide.md](glossary-guide.md).
- **Concepts:** give each concept one canonical page. Other pages link to it
  rather than duplicating. This keeps the handbook DRY and refactorable.

## Related-content sections

End substantial pages with a `## See also` section listing 2–5 relevant links:

```markdown
## See also

- [Shuffle](../90-reference/glossary.md#shuffle) — the operation behind wide transformations.
- [Join strategies](join-strategies.md) — how the optimizer picks a join.
```

## Bidirectional links

When page A depends heavily on page B, link B back to A too (e.g. an overview
links to deep-dives, and each deep-dive links back to the overview). This
prevents orphan pages.

## Assets

- Images/diagrams are referenced with relative paths into `assets/` and always
  carry alt text (see [diagram-standards.md](diagram-standards.md)).

## Link hygiene / avoiding rot

- **Prefer moving over deleting.** If you must move a page, update every
  inbound link in the same PR. Grep before you move:

  ```bash
  rg -n "old-page-name" --glob "*.md"
  ```

- Run the link + anchor check before releasing (also enforced in CI):

  ```bash
  make check-links   # or: python3 scripts/check_links.py
  ```

- For pages that had significant external traffic, leave a short stub with
  `status: deprecated` linking to the new location rather than 404-ing readers.

## External links

- Link to authoritative sources (official Spark docs, JIRA, papers).
- Include enough context that the link is useful even if it later breaks.
