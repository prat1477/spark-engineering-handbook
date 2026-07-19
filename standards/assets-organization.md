# Assets Organization

All non-Markdown media lives under [`assets/`](../assets/), organized so it stays
findable and mirrors the content structure.

## Layout

```text
assets/
├── README.md
├── diagrams/
│   ├── src/          # editable diagram sources (.mmd, .drawio)
│   │   └── <section>/
│   └── exports/      # rendered diagrams embedded by pages (.svg, .png)
│       └── <section>/
├── images/           # photos, screenshots-as-figures, logos
│   └── <section>/
├── screenshots/      # UI screenshots (Spark UI, dashboards)
│   └── <section>/
└── downloads/        # sample configs, notebooks, datasets referenced by pages
    └── <section>/
```

## Rules

- **Mirror the book structure.** Put an asset used by
  `docs/books/01-engineering-mastery/` in an `engineering-mastery/` subfolder of
  the relevant asset type. This keeps related things together and makes bulk
  refactors predictable.
- **Descriptive, kebab-case names** — `executor-memory-layout.svg`, not
  `img1.svg`. Follow [naming-conventions.md](naming-conventions.md).
- **Diagram sources and exports share a base name** and section subfolder; see
  [diagram-standards.md](diagram-standards.md).
- **Commit sources, not just outputs.** Editable diagram sources are the truth;
  exports are what pages embed.
- **Optimize before committing.** Compress PNGs, prefer SVG, keep screenshots
  reasonably sized. Large binaries bloat clone size forever.

## Referencing assets from pages

Use relative paths and always include alt text:

```markdown
![Executor memory regions and their sizes](../../assets/images/engineering-mastery/executor-memory-layout.svg)
```

## When to inline vs. file

- Simple Mermaid diagrams: **inline** in the page (no asset file needed).
- Reused, complex, or hand-laid-out diagrams: store as **files** under
  `assets/diagrams/`.

## Large or binary assets

- Keep sample datasets small; link to an external source for anything large
  rather than committing it.
- If large binaries become unavoidable, introduce Git LFS in a dedicated PR and
  document it here first.

## Housekeeping

- When a page is deleted or moved, move or delete its orphaned assets in the
  same PR.
- Periodically prune unreferenced files (grep for the filename across `docs/`).
