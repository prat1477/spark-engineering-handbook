# Chapter Style Guide

The contract every chapter and lesson in this handbook follows. Its job is to make
the whole handbook read like **one professional author** wrote it — deep enough to
prepare you for interviews and real engineering, with **no padding**.

This guide governs **structure and consistency**. For the finer editorial mechanics
(voice, casing, code, tables, source references), follow
[`standards/authoring-style-guide.md`](standards/authoring-style-guide.md); for term
definitions, the [glossary](docs/90-reference/glossary.md) is the single source of
truth. Where this guide and the authoring guide overlap, this guide wins on
structure and the authoring guide wins on wording.

The reference implementation of every rule below is
[Module 2, Lesson 1](docs/books/01-engineering-mastery/module-02-apis-and-execution-internals/01-evolution-of-spark-apis.md).
When in doubt, copy its shape.

## The goal: authored, not generated

Three tests decide whether a chapter is good. A reviewer (or the author) should be
able to answer "yes" to all three.

- **Would a senior engineer have written this?** Lead with the point, be specific,
  give numbers and versions, and explain *why*, not just *what*.
- **Does every sentence earn its place?** Cut restated ideas, throat-clearing, and
  filler. Depth comes from explaining mechanisms, not from length.
- **Is it useful for an interview and for real work?** Prefer the mechanism and the
  trade-off over exhaustive enumerations (do not list every config just to be
  thorough).

> [!IMPORTANT]
> "No unnecessary detail" is a rule, not an aspiration. If a paragraph does not
> change how the reader thinks or acts, delete it.

## Canonical chapter structure

Every chapter uses the same sections, in this order. Sections marked *required*
appear in every chapter; the rest appear when the topic calls for them.

| Order | Section | Required | Purpose |
| --- | --- | --- | --- |
| 1 | Front matter | Yes | Metadata (see below). |
| 2 | `# Title` (one H1) | Yes | The chapter title. |
| 3 | Lead paragraph (no heading) | Yes | BLUF: what this covers and why it matters. |
| 4 | `## Overview` | Yes | The problem, the scope, and the Spark version. |
| 5 | `## Learning objectives` | Yes | 5–10 bullets of what the reader will be able to do. |
| 6 | `## N. <Concept>` sections | Yes | The body. Numbered. One per major concept. |
| 7 | `## Common misconceptions` | No | Myth → correction table or list. |
| 8 | `## Revision notes` | Yes | Condensed recall: the pipeline, key tables, one-liners. |
| 9 | `## Exercises` | Yes | Practice prompts. No solutions. |
| 10 | `## Thought experiments` | Yes | Open-ended, staff-level reasoning prompts. |
| 11 | `## Source references` | No | Version-pinned links to the Spark source, when internals are discussed. |
| 12 | `## Key takeaways` | Yes | The few things to remember. |
| 13 | `## See also` | Yes | Related lessons and the matching chapters in other books. |
| 14 | `## Terms introduced` | Yes | New glossary terms defined on the page, linked. |

Required front matter fields:

```yaml
---
title: "Lesson N — Title"
description: One sentence describing the chapter.
status: draft            # draft | review | stable
audience: advanced       # beginner | intermediate | advanced
tags: [module-N, ...]
owner: "@spark-handbook/maintainers"
created: YYYY-MM-DD
updated: YYYY-MM-DD       # today's date on every edit
---
```

## Heading hierarchy

The hierarchy is identical in every chapter so navigation and search stay
predictable.

- `#` — the chapter title. **Exactly one** per file.
- `##` — top-level sections. Body concept sections are **numbered** (`## 4. RDD`).
- `###` — a concept's facets (see below) or a sub-concept.
- `####` — only for a genuine breakdown inside a facet. Avoid going deeper.
- **Headings use sentence case** ("Internal working", not "Internal Working").
- Never skip a level (no `##` followed directly by `####`).

## Concept depth: scale to importance

Do **not** apply a rigid template to every concept — that is what makes writing feel
generated. Match the treatment to the concept's weight.

| Concept weight | Treatment |
| --- | --- |
| **Major** (its own `## N.` section) | Use the facets below that apply, plus the two required callouts. |
| **Minor** (a `###` inside a section) | 2–4 sentences: define it, explain it, move on. No facet headings. |

Facet headings for a **major** concept, used **only when they add value** (in this
order when present):

- `### Definition`
- `### Motivation` — why it exists / the problem it solves
- `### Internal working` — how it works, from first principles
- `### Spark source code connection` — the class/file responsible
- `### Production usage`
- `### Performance considerations`
- `### Common mistakes`
- `### Spark UI connection`

> [!TIP]
> If a facet has nothing substantial to say for a given concept, omit it. An empty
> "Performance considerations: N/A" is noise.

## Required callouts

Every **major** section includes **one `Production Insight` and one `Interview
Insight`** callout, placed next to the content they qualify. They use the portable
blockquote-with-bold-label form so they render on GitHub, in Cursor, and on the
site.

```markdown
> **Production Insight**
> One operational takeaway — a caveat, a default, or a safe practice. 1–4 lines.

> **Interview Insight**
> What an interviewer probes here and how to frame the answer. 1–4 lines.
```

Optional callouts, used sparingly:

- `> **Performance note**` — a specific tuning or cost point (see
  [authoring-style-guide.md](standards/authoring-style-guide.md#semantic-note-types)).
- `> [!WARNING]` — a likely pitfall; `> [!NOTE]` / `> [!TIP]` for generic emphasis.

Rules: one idea per callout; do not stack several in a row; use the **exact label
text** so they stay searchable.

## Terminology consistency

Use **one term for one concept**, everywhere, matching the
[glossary](docs/90-reference/glossary.md). Link the first mention on a page to the
glossary. Expand an acronym on first use: "Adaptive Query Execution (AQE)."

A few canonical choices that are easy to get wrong:

| Use | Not |
| --- | --- |
| Physical plan | Execution plan |
| Logical plan | Query tree |
| DataFrame, Dataset | Dataframe, DataSet |
| shuffle, driver, executor (lowercase in prose) | Shuffle, Driver, Executor |
| RDD | Rdd |
| Adaptive Query Execution (AQE) | AQE (unexpanded on first use) |

The full terminology table lives in
[authoring-style-guide.md](standards/authoring-style-guide.md#terminology).

## Diagrams

- **Prefer Mermaid** for architecture, flows, and hierarchies. It is version
  controlled, diffable, and renders on GitHub and the site — no binary exports to
  maintain.
- Use `flowchart LR` for pipelines/flows and `flowchart TD` for hierarchies.
- Node labels must match glossary terms.
- Follow every diagram with a sentence that says what it shows; never leave a
  diagram to speak for itself.
- Use a screenshot only for the Spark UI, stored per
  [assets-organization.md](standards/assets-organization.md).

```mermaid
flowchart LR
  a[User code] --> b[DataFrame] --> c[Physical plan] --> d["RDD[InternalRow]"]
```

## Code examples

- Minimal and runnable; show the smallest snippet that makes the point.
- Always tag the language: ` ```python `, ` ```scala `, ` ```sql `, ` ```text `.
- **PySpark first**; add Scala or Java only when it adds something.
- Prefer built-in functions over UDFs in examples; use realistic names
  (`orders_df`, not `df1`); never include secrets or real endpoints.
- Put command output in a separate ` ```text ` block only when it clarifies.

## Tone

- Active voice, present tense; second person ("you") for guidance.
- Short paragraphs (1–4 sentences); prefer tables and lists to walls of prose.
- Ban filler (*simply, just, obviously*), hype (*blazing-fast, seamless*), and vague
  intensifiers (*very, really*) — replace the last with a number.
- State the Spark version whenever behavior is version-specific.

## Copy-paste chapter skeleton

Start every new chapter from this skeleton.

````markdown
---
title: "Lesson N — Title"
description: One sentence.
status: draft
audience: advanced
tags: [module-N, topic]
owner: "@spark-handbook/maintainers"
created: YYYY-MM-DD
updated: YYYY-MM-DD
---

# Lesson N — Title

Lead paragraph: what this covers and why it matters (BLUF).

## Overview

The problem, the scope, and the Spark version this describes.

## Learning objectives

- ...

## 1. <First concept>

### Definition

### Internal working

```mermaid
flowchart LR
  a[Input] --> b[Output]
```

> **Production Insight**
> ...

> **Interview Insight**
> ...

## 2. <Next concept>

...

## Common misconceptions

| Claim | Why it is wrong |
| --- | --- |

## Revision notes

## Exercises

## Thought experiments

## Source references

## Key takeaways

- ...

## See also

- ...

## Terms introduced

- ...
````

## Before you finish: checklist

- [ ] Front matter complete; `updated` is today; `status`/`audience` correct.
- [ ] Structure matches the canonical order; headings are sentence case, one H1.
- [ ] Every major section has one `Production Insight` and one `Interview Insight`.
- [ ] Chapter ends with `Revision notes`, `Exercises`, and `Thought experiments`.
- [ ] Architecture shown with Mermaid; each diagram has an explaining sentence.
- [ ] Terminology matches the glossary; first mentions linked; acronyms expanded.
- [ ] No filler, hype, or vague intensifiers; claims are specific and versioned.
- [ ] `Terms introduced` lists new glossary terms; new terms added to the glossary.
- [ ] `make check` passes (markdownlint, link/anchor check, strict build).

## Reusable generation prompt

Paste this into Cursor to generate a conforming chapter:

```text
Write <topic> as a chapter for the Spark Engineering Handbook (Book 1).
Follow STYLE_GUIDE.md exactly:
- Use the canonical chapter structure and sentence-case heading hierarchy.
- Explain from first principles for senior/staff engineers; explain WHY, not just WHAT.
- Give each major concept the facets that apply (definition, internal working,
  source connection, production, performance, common mistakes, Spark UI).
- Include exactly one Production Insight and one Interview Insight callout per major
  section.
- Prefer Mermaid for architecture; PySpark-first code, Scala/Java only when useful.
- End with Revision notes, Exercises, Thought experiments, Key takeaways, See also,
  and Terms introduced.
- Match terminology to the glossary; link first mentions.
- No filler and no unnecessary detail. State the Spark version for version-specific
  behavior. Ensure `make check` passes.
```

## Relationship to other standards

- [`standards/authoring-style-guide.md`](standards/authoring-style-guide.md) —
  editorial mechanics (voice, terminology, code, callouts). This guide sets the
  chapter *structure*; the authoring guide sets the *wording*.
- [`templates/`](templates/README.md) — copy-me scaffolds per book. This guide
  governs **Engineering Mastery** chapters; the
  [Interview Companion](docs/books/02-interview-companion/index.md) is a *derived*
  book with its own 12-section chapter contract
  ([template](templates/chapter-interview-companion.md)).
- [`docs/90-reference/glossary.md`](docs/90-reference/glossary.md) — the single
  source of truth for terms.
- [`CONTRIBUTING.md`](CONTRIBUTING.md) — the contribution workflow.
