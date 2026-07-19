# Diagrams: `<section>`

Source diagrams for the `<section>` part of the handbook. See
[`standards/diagram-standards.md`](../../../standards/diagram-standards.md).

<!-- Copy this file into assets/diagrams/src/<section>/README.md and edit. -->

## Files

| Source | Export | Used by |
| --- | --- | --- |
| `example.mmd` | `../../exports/<section>/example.svg` | `docs/<section>/some-page.md` |

## Regenerating exports

```bash
npx @mermaid-js/mermaid-cli \
  -i assets/diagrams/src/<section>/example.mmd \
  -o assets/diagrams/exports/<section>/example.svg
```

Draw.io (`.drawio`) sources are edited in diagrams.net and exported to the
matching path under `exports/<section>/`.
