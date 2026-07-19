# Assets

Media for the handbook — diagrams, images, screenshots, and downloadable
samples. The rules for this folder live in
[`standards/assets-organization.md`](../standards/assets-organization.md).

## Structure

| Folder | Contents |
| --- | --- |
| `diagrams/src/` | Editable diagram **sources** (`.mmd`, `.drawio`). The source of truth. |
| `diagrams/exports/` | Rendered diagram **exports** (`.svg`, `.png`) embedded by pages. |
| `images/` | Figures, logos, and illustrative images. |
| `screenshots/` | UI screenshots (Spark UI, dashboards, tools). |
| `downloads/` | Sample configs, notebooks, and small datasets referenced by pages. |

Each type folder mirrors the book structure (e.g.
`diagrams/exports/engineering-mastery/`). Names are kebab-case and descriptive; a
diagram source and its export share the same base name.
