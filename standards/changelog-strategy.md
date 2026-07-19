# Changelog Strategy

The [`CHANGELOG.md`](../CHANGELOG.md) is a human-readable, curated record of what
changed between released versions. It complements (does not replace) Git
history.

## Format

We follow [Keep a Changelog](https://keepachangelog.com/en/1.1.0/) with
categories adapted for documentation:

- **Added** — new pages, sections, diagrams, or standards.
- **Changed** — revisions to existing content or structure.
- **Fixed** — corrected errors, broken links, typos.
- **Deprecated** — content marked for future removal.
- **Removed** — content deleted (only in a MAJOR release).

## Workflow

1. **Every content PR** adds a bullet under the `## [Unreleased]` section in the
   appropriate category. This is enforced by the
   [PR checklist](../.github/PULL_REQUEST_TEMPLATE.md).
2. Bullets are concise, reader-facing, and link to the affected page:

   ```markdown
   ### Added
   - Shuffle tuning chapter under [Engineering Mastery](docs/books/01-engineering-mastery/index.md).
   ```

3. **At release time**, rename `[Unreleased]` to the new version:

   ```markdown
   ## [1.2.0] - 2026-07-09
   ```

   then create a fresh empty `[Unreleased]` block at the top, and tag the commit
   per [versioning-strategy.md](versioning-strategy.md).

## Rules

- Newest version first (reverse chronological).
- One bullet per meaningful change; group by category.
- Write for readers of the handbook, not for reviewers of the code.
- Keep compare/diff links at the bottom of the file, updated each release.
- Never rewrite history of an already-released section of the changelog.

## Relationship to other records

| Record | Answers | Granularity |
| --- | --- | --- |
| `CHANGELOG.md` | "What changed between releases?" | Per release |
| Front-matter `updated` | "When was this page last touched?" | Per page |
| Git history | "Who changed exactly what, and when?" | Per commit |
| [ADRs](../docs/adr/index.md) | "Why did we decide this?" | Per decision |
