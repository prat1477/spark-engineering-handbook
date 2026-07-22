# Documentation Standards

This folder is the **rulebook for the documentation system itself** — the
conventions that keep the Spark Engineering Handbook consistent, searchable, and
refactorable as it grows over months and many contributors.

Read [`CONTRIBUTING.md`](../CONTRIBUTING.md) first for the workflow. This folder
is the detailed reference behind that workflow.

## Index

| Standard | What it governs |
| --- | --- |
| [../STYLE_GUIDE.md](../STYLE_GUIDE.md) | **Chapter structure contract.** Canonical section order, heading hierarchy, required `Production Insight` + `Interview Insight` callouts, closing sections, and a copy-paste skeleton. |
| [authoring-style-guide.md](authoring-style-guide.md) | **Start here to write.** Style, tone, terminology, formatting, and the handbook's semantic note types. |
| [naming-conventions.md](naming-conventions.md) | Folder/file/anchor/asset naming and section numbering. |
| [markdown-standards.md](markdown-standards.md) | Front matter, headings, callouts, code blocks, page anatomy. |
| [diagram-standards.md](diagram-standards.md) | Mermaid vs. Draw.io, sources vs. exports, styling. |
| [versioning-strategy.md](versioning-strategy.md) | SemVer for docs, releases, tags, published versions. |
| [changelog-strategy.md](changelog-strategy.md) | Keep a Changelog format and the release workflow. |
| [cross-reference-strategy.md](cross-reference-strategy.md) | Relative links, anchors, glossary links, link hygiene. |
| [glossary-guide.md](glossary-guide.md) | How the single-source glossary is structured and linked. |
| [assets-organization.md](assets-organization.md) | Where images, diagrams, and downloads live. |

## Principles

These standards all serve five long-term goals:

1. **Single source of truth** — define a thing once, link to it everywhere.
2. **Stable identifiers** — links target slugs and anchors, not positions, so
   content can be reordered without breaking references.
3. **Diff-friendliness** — one sentence per line, committed diagram sources,
   small focused pages.
4. **Discoverability** — consistent front matter, tags, and naming make search
   and navigation reliable.
5. **Low-friction change** — templates and clear rules make incremental updates
   cheap.
