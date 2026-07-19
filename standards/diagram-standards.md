# Diagram Standards

Diagrams are first-class content. To stay maintainable, **every diagram is
version-controlled as editable source**, not just as an image.

## Choosing a tool

| Use | When |
| --- | --- |
| **Mermaid** (preferred) | Flowcharts, sequence, ER, state, and Gantt diagrams that can live as text. Renders natively on GitHub and in the site. |
| **Draw.io / diagrams.net** (`.drawio`) | Complex, hand-laid-out diagrams that Mermaid can't express cleanly. |

Prefer Mermaid whenever possible: it diffs cleanly, needs no export step, and is
searchable.

## Mermaid: inline

For most diagrams, embed Mermaid directly in the page inside a fenced block:

````markdown
```mermaid
flowchart LR
  driver[Driver] --> executor1[Executor]
  driver --> executor2[Executor]
```
````

- GitHub and Material for MkDocs both render these natively — no export needed.
- Keep node IDs meaningful and labels short.

## Mermaid & Draw.io: file-based sources

When a diagram is large, reused across pages, or hand-drawn, store it as a file:

```text
assets/diagrams/src/<section>/<name>.mmd      # Mermaid source
assets/diagrams/src/<section>/<name>.drawio   # Draw.io source
assets/diagrams/exports/<section>/<name>.svg  # rendered export
```

- **Source and export share the same base name and section subfolder.**
- Commit **both** the source and the export. The source is the truth; the export
  is what pages embed so readers (and GitHub) always see an image.
- Prefer **SVG** exports (crisp, small, diff-visible). Use PNG only when SVG is
  not viable.

## Embedding an exported diagram

```markdown
![Spark job execution flow: driver schedules stages onto executors](../../assets/diagrams/exports/engineering-mastery/execution-flow.svg)
```

- **Alt text is mandatory** and must describe the diagram's meaning, not just
  its title (accessibility + search).
- Add a caption line beneath when helpful.

## Styling conventions

- Left-to-right (`LR`) for pipelines/flows; top-down (`TD`) for hierarchies.
- Consistent vocabulary for Spark components (Driver, Executor, Task, Stage,
  Shuffle) — match the [glossary](../docs/90-reference/glossary.md) terms.
- Don't encode meaning in color alone; label everything.
- Keep one idea per diagram. Split rather than cram.

## Maintenance

- When the concept changes, **update the source and re-export in the same PR.**
- Never edit an exported SVG/PNG by hand.
- Each diagram source folder may include a short `README.md` (see the
  [diagram readme template](../templates/diagram-readme.md)) noting how to
  regenerate exports.

## Regenerating exports

Mermaid CLI example:

```bash
npx @mermaid-js/mermaid-cli -i assets/diagrams/src/engineering-mastery/execution-flow.mmd \
  -o assets/diagrams/exports/engineering-mastery/execution-flow.svg
```

Draw.io files are edited in the diagrams.net app/extension and exported to the
matching `exports/` path.
