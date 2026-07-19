# Versioning Strategy

The handbook is versioned so readers can trust a stable snapshot while
contributors keep editing, and so we can publish multiple versions side by side.

## What we version

We version the **handbook as a whole** using [Semantic Versioning](https://semver.org/)
adapted for documentation: `MAJOR.MINOR.PATCH`.

| Part | Bump when… | Examples |
| --- | --- | --- |
| **MAJOR** | A restructure or rewrite changes the handbook's shape in a way that breaks external links or reading paths. | Renaming/removing sections, changing the URL scheme. |
| **MINOR** | New content is added in a backward-compatible way. | New pages, new sections, substantial new material. |
| **PATCH** | Corrections that don't add topics. | Typos, clarifications, broken-link fixes, diagram tweaks. |

The current version is recorded in [`VERSION.md`](../VERSION.md) (the single
source of truth), described for readers in [`CHANGELOG.md`](../CHANGELOG.md), and
pinned by the Git tag. Each book also carries its own version in `VERSION.md`,
with progress tracked in [`BOOK_STATUS.md`](../BOOK_STATUS.md).

## Per-page versioning

Individual pages are **not** given their own version numbers. Instead each page
carries lifecycle metadata in its front matter:

- `status:` — `scaffold` / `draft` / `living` / `stable` / `deprecated`.
- `created:` and `updated:` dates.

Git history is the authoritative per-page changelog; the front-matter `updated`
date is the human-visible signal.

## Releases & tags

1. Accumulate changes under `[Unreleased]` in the changelog.
2. To cut a release, move `[Unreleased]` entries under a new
   `## [X.Y.Z] - YYYY-MM-DD` heading (see
   [changelog-strategy.md](changelog-strategy.md)).
3. Update [`VERSION.md`](../VERSION.md) (handbook and any changed book versions)
   and, where relevant, [`BOOK_STATUS.md`](../BOOK_STATUS.md).
4. Tag the commit:

   ```bash
   git tag -a v1.2.0 -m "Handbook v1.2.0"
   git push origin v1.2.0
   ```

Tags are immutable snapshots. Never move a published tag.

## Published versions (future)

When the site is published, [`mike`](https://github.com/jimporter/mike) manages
multiple live versions keyed by the Git tags:

```bash
mike deploy 1.2 latest --update-aliases
mike set-default latest
```

- Readers get a version switcher; `latest` always points at the newest release.
- Older majors remain available for teams pinned to an older Spark baseline.

## Deprecation

- Mark superseded pages `status: deprecated` and add a note at the top linking
  to the replacement. Do not delete them within a MAJOR line — removal is a
  MAJOR change.
- Record structural decisions that drive a MAJOR bump as an
  [ADR](../docs/adr/index.md).

## Spark version coverage

The handbook's version is independent of Apache Spark's version. When content is
specific to a Spark release, state the applicable Spark version(s) inline on the
page rather than forking the whole handbook.
