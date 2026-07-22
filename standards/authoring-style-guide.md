# Authoring Standards

The editorial rulebook for the Spark Engineering Handbook. **Every content update
must follow these rules.** They keep four books, many contributors, and years of
edits reading as if written by one careful author.

This guide is the canonical home for **how we write** (style, tone, terminology,
formatting, and the handbook's special note types). It complements — and does not
repeat — the mechanical Markdown rules in
[markdown-standards.md](markdown-standards.md) and the deep standards for
diagrams, cross-references, versioning, changelogs, the glossary, and numbering,
which are summarized and linked at the end.

> [!IMPORTANT]
> Read this together with [`CONTRIBUTING.md`](../CONTRIBUTING.md) before writing.
> When a rule here conflicts with a linked deep standard, the deep standard wins
> for its topic; this guide wins for style and voice.

## Contents

- [Writing style](#writing-style)
- [Tone](#tone)
- [Voice per book](#voice-per-book)
- [Terminology](#terminology)
- [Code formatting](#code-formatting)
- [Table formatting](#table-formatting)
- [Callout formatting](#callout-formatting)
- [Semantic note types](#semantic-note-types) (Performance note, Interview Insight, Production Insight)
- [Source code reference formatting](#source-code-reference-formatting)
- [Standards summarized elsewhere](#standards-summarized-elsewhere) (diagrams, cross-references, chapter numbering, versioning, changelog, glossary)
- [Authoring checklist](#authoring-checklist)

---

## Writing style

- **Lead with the point (BLUF).** State the conclusion first, then support it.
- **Active voice, present tense.** "Spark schedules tasks," not "tasks are
  scheduled" or "Spark will schedule."
- **One sentence per line** in the source (see
  [markdown-standards.md](markdown-standards.md#prose)). Keeps diffs and reviews
  precise.
- **Short paragraphs** — 1–4 sentences. Prefer lists and tables over walls of
  prose.
- **Be concrete and specific.** Give numbers, defaults, and examples instead of
  vague qualifiers ("fast," "large," "a lot").
- **Define before use.** Introduce a concept (and link it to the
  [glossary](../docs/90-reference/glossary.md)) before relying on it.
- **Show, then tell.** Pair claims with a minimal example, a diagram, or a
  measurement.
- **Cite non-obvious claims.** Link to official docs, JIRA, a benchmark, or an
  incident. Never assert performance behavior without a source or a repro.
- **State the Spark version** whenever behavior is version-specific
  (e.g. "As of Spark 3.2, AQE is enabled by default").
- **Prefer the simplest correct explanation.** Add depth in layers, not in one
  dense paragraph.

### Words to avoid

- Filler and false ease: *simply, just, obviously, of course, easy, trivial*.
- Hype and marketing: *blazing-fast, seamless, cutting-edge, revolutionary*.
- Vague intensifiers: *very, really, extremely* — replace with a number.
- Temporal rot: *currently, recently, new* — say the version or date instead.

## Tone

- **Professional and precise** — an experienced engineer talking to a peer.
- **Pragmatic** — favor what works in practice; call out trade-offs honestly.
- **Vendor-neutral** — describe managed platforms factually; no favoritism.
- **Respectful and inclusive** — never condescending; assume competence.
- **Second person ("you")** for guidance; **first person plural ("we")** only for
  handbook conventions, not Spark behavior.
- **Honest about uncertainty** — if something is version-dependent or debated,
  say so rather than overstating.

## Voice per book

The four books share this style but differ in register. Match the book you are
writing for (see the [books map](../docs/books/index.md)).

| Book | Register | Typical length | Emphasis |
| --- | --- | --- | --- |
| [Engineering Mastery](../docs/books/01-engineering-mastery/index.md) | Explanatory, thorough | Full prose + examples | The "why" and the "how" |
| [Interview Revision Guide](../docs/books/02-interview-revision-guide/index.md) | Crisp, Q&A-oriented | Key points + model answers | Recall and framing |
| [Production Playbook](../docs/books/03-production-playbook/index.md) | Directive, procedural | Steps, runbooks, checklists | Safe, repeatable action |
| [Interview Cheat Sheet](../docs/books/04-interview-cheat-sheet/index.md) | Terse, reference | Tables and one-liners | Speed of lookup |

## Terminology

The [glossary](../docs/90-reference/glossary.md) is the single source of truth for
definitions. This section fixes **spelling, casing, and usage** so terms are
written identically everywhere (which also makes search reliable).

### Product and API names

Write these exactly as shown:

| Correct | Not |
| --- | --- |
| Apache Spark (first mention), then Spark | spark, Apache spark |
| DataFrame, Dataset | Dataframe, dataset, DataSet |
| RDD (Resilient Distributed Dataset) | Rdd, rdd |
| Spark SQL, Structured Streaming | SparkSQL, structured streaming |
| Catalyst, Tungsten | catalyst, tungsten |
| Adaptive Query Execution (AQE) | adaptive query execution |
| PySpark, `spark-submit` | Pyspark, Spark Submit |
| Delta Lake, Apache Iceberg, Apache Hudi | delta, iceberg, hudi |
| Kubernetes (K8s in tables only), YARN | kubernetes, Yarn |

### Common nouns

Spark runtime concepts are **lowercase** in prose: driver, executor, task, stage,
job, partition, shuffle, worker, cluster manager. Capitalize only at the start of
a sentence or when part of a UI label.

### Acronyms

- Expand on **first use per page**: "Adaptive Query Execution (AQE)," then "AQE."
- Exception: the [Cheat Sheet](../docs/books/04-interview-cheat-sheet/index.md)
  may use well-known acronyms unexpanded.

### Configuration keys and identifiers

Always in inline code: `spark.sql.shuffle.partitions`, `repartition()`,
`org.apache.spark.sql.Dataset`. See
[source code reference formatting](#source-code-reference-formatting).

### Units and numbers

- Use the unit style Spark uses in context (e.g. `4g`, `512m` for memory configs).
- For sizes in prose, use IEC units for memory (MiB, GiB) and be explicit.
- Write out numbers zero to nine in prose; use numerals for 10+ and all
  measurements.

### Inclusive language

Do not use "master/slave." Use driver/executor, primary/replica, or
primary/worker as appropriate.

## Code formatting

Mechanics (fencing, language tags) live in
[markdown-standards.md](markdown-standards.md#code-blocks). Editorial rules:

- **Minimal and runnable.** Show the smallest snippet that makes the point; omit
  boilerplate with a comment (`# ...`) rather than deleting context silently.
- **Always tag the language** — ` ```python `, ` ```scala `, ` ```sql `,
  ` ```bash `, ` ```text ` for output/trees.
- **Prefer the DataFrame/SQL APIs** in examples unless the topic is RDDs.
- **Provide PySpark and Scala** for API-level examples when practical, using
  [tabs](https://squidfunk.github.io/mkdocs-material/reference/content-tabs/) on
  the site; PySpark first.
- **Realistic names.** Use meaningful identifiers (`orders_df`, not `df1`).
- **No secrets or real endpoints.** Use placeholders like
  `s3://example-bucket/path` and `<jdbc-url>`.
- **Show output when it clarifies**, in a separate ` ```text ` block; do not
  interleave `>>>` prompts with output unless demonstrating a REPL session.
- **Comment intent, not syntax.** Explain *why*, per
  [making code changes](../CONTRIBUTING.md).
- **Attribute borrowed code.** Snippets adapted from external sources must note
  the source and respect its license; handbook snippets are MIT
  (see [LICENSE](../LICENSE)).

## Table formatting

- Use tables for **reference data and comparisons**, not for narrative.
- Always include a header row and the alignment row (`| --- |`).
- Keep cells terse — a few words; move detail to prose or footnotes.
- Put identifiers, configs, and values in inline code.
- Keep column count small enough to render on GitHub without horizontal scroll
  (aim for 5 or fewer).
- One concept per table; split rather than widen.
- Left-align text; you may right-align numeric columns (`| ---: |`).

## Callout formatting

Use [GitHub alerts](https://docs.github.com/get-started/writing-on-github/getting-started-with-writing-and-formatting-on-github/basic-writing-and-formatting-syntax#alerts)
for generic emphasis. They render on GitHub and on the published site.

```markdown
> [!NOTE]
> Neutral, supplementary information.

> [!TIP]
> A recommended practice.

> [!IMPORTANT]
> Essential information the reader must not miss.

> [!WARNING]
> A likely pitfall or risk.

> [!CAUTION]
> A dangerous action with serious consequences.
```

Rules:

- One idea per callout; keep to 1–4 lines.
- Don't nest callouts or stack several in a row.
- Don't use a callout for content that belongs in the main flow.

## Semantic note types

The handbook adds **three semantic note types** for recurring, cross-cutting
guidance. They use a portable pattern — a blockquote whose **first line is a bold
label** — so they render everywhere (GitHub, Cursor, and the site) and are easy to
search and, later, to restyle.

Use this exact form, labels included:

### Performance note

For tuning, cost, and efficiency guidance. Most common in
[Engineering Mastery](../docs/books/01-engineering-mastery/index.md) (Part VI) and
the [Cheat Sheet](../docs/books/04-interview-cheat-sheet/index.md).

```markdown
> **Performance note**
> Broadcasting the smaller side avoids a shuffle when it fits within
> `spark.sql.autoBroadcastJoinThreshold` (default 10 MiB, Spark 3.x).
```

### Interview Insight

For what interviewers probe and how to frame an answer. Most common in the
[Revision Guide](../docs/books/02-interview-revision-guide/index.md) and
[Cheat Sheet](../docs/books/04-interview-cheat-sheet/index.md).

```markdown
> **Interview Insight**
> Expect a follow-up on *why* wide transformations force a shuffle. Tie your
> answer back to stage boundaries.
```

### Production Insight

For operational caveats, safety, and reliability. Most common in the
[Production Playbook](../docs/books/03-production-playbook/index.md) and
[Engineering Mastery](../docs/books/01-engineering-mastery/index.md) Part VIII.

```markdown
> **Production Insight**
> Changing `spark.sql.shuffle.partitions` after a streaming checkpoint exists can
> break state recovery. Plan a controlled restart.
```

Rules for all three:

- Use the **exact label text** (`Performance note`, `Interview Insight`,
  `Production Insight`) so they are searchable and styleable.
- Keep to 1–4 lines and a single point; link to the canonical chapter for depth.
- Place next to the content they qualify, not in clusters.
- Do not overuse — if a page is mostly notes, it needs restructuring.
- On the published site these may be mapped to custom Material admonitions; the
  blockquote form above remains the canonical, portable source.

## Source code reference formatting

How to refer to code and configuration precisely and durably.

### Identifiers

- Inline code for every identifier: classes (`Dataset`), methods
  (`groupByKey()`), packages (`org.apache.spark.sql`), file paths
  (`conf/spark-defaults.conf`), and config keys (`spark.executor.memory`).
- Use fully-qualified class names on first reference when ambiguity is possible.

### Configuration properties

When documenting a config, give the key, default, and the version it applies to:

```markdown
`spark.sql.adaptive.enabled` — enables AQE. Default: `true` (since Spark 3.2).
```

### Referencing Apache Spark source

- Link to a **version-pinned permalink**, never a moving branch. Use a release
  tag (e.g. `.../blob/v3.5.1/...`) or a commit SHA, not `master`/`main`.
- Name the class or file and the Spark version in the link text.
- Example: `[ShuffleExchangeExec (Spark 3.5.1)](https://github.com/apache/spark/blob/v3.5.1/sql/core/src/main/scala/org/apache/spark/sql/execution/exchange/ShuffleExchangeExec.scala)`.

### Referencing official API docs

- Link to the versioned API docs, keeping the version in the URL
  (e.g. `https://spark.apache.org/docs/3.5.1/api/...`).

### Referencing example files in this repo

- Downloadable samples live under [`assets/downloads/`](../assets/README.md);
  link to them with relative paths per
  [assets-organization.md](assets-organization.md).

### Citing existing code lines (reviews and deep dives)

When quoting a specific range from a file in this repository, use the code
reference form with line numbers and path so tools can resolve it, and keep the
quote minimal. Prefer linking over pasting large blocks.

## Standards summarized elsewhere

These requested rules have dedicated, canonical standards. The essentials are
summarized here; **follow the linked document for the full rules.**

### Diagram conventions

Mermaid-first; commit editable sources alongside exports; mandatory, meaningful
alt text; left-to-right for flows, top-down for hierarchies; vocabulary must match
the glossary. → [diagram-standards.md](diagram-standards.md).

### Cross-reference rules

Relative links only; descriptive link text; link to files then anchors; treat
anchors as a contract; define-once/link-many; add a `See also` section; check
links before release. → [cross-reference-strategy.md](cross-reference-strategy.md).

### Chapter numbering

Books are numbered `01…`; Parts use roman numerals; chapters are numbered
continuously within a book; sections use `chapter.section`; chapter **files are
not** prefixed with numbers so slugs stay stable. →
[naming-conventions.md](naming-conventions.md#content-structure-and-numbering).

### Versioning rules

SemVer for the handbook as a whole (MAJOR = breaking restructure, MINOR = new
content, PATCH = corrections); pages carry `status` + `updated`, not their own
version; releases are Git-tagged; multiple versions via `mike`. →
[versioning-strategy.md](versioning-strategy.md).

### Changelog rules

Every content PR adds a bullet under `## [Unreleased]` in the right category
(Added/Changed/Fixed/Deprecated/Removed), written for readers; entries are
promoted to a version heading at release. →
[changelog-strategy.md](changelog-strategy.md).

### Glossary update rules

Define each term once, alphabetically, as an `###` entry with a 1–3 sentence
blockquote and `See also` links; link the first mention on a page to the glossary;
never rename a term anchor without updating inbound links. →
[glossary-guide.md](glossary-guide.md).

## Authoring checklist

Before opening a PR, confirm:

- [ ] Front matter complete; `updated` set to today; correct `status` and `audience`.
- [ ] Written in the [style](#writing-style) and [tone](#tone) above, matching the [book's voice](#voice-per-book).
- [ ] Terminology, casing, and identifiers follow [Terminology](#terminology).
- [ ] Code examples are minimal, runnable, language-tagged, and secret-free.
- [ ] Tables are terse, headed, and narrow.
- [ ] Callouts and [semantic notes](#semantic-note-types) use the exact required forms and aren't overused.
- [ ] Source/config references are version-pinned and precise.
- [ ] First mention of each term links to the [glossary](../docs/90-reference/glossary.md); new terms added.
- [ ] Cross-references are relative and resolve; a `See also` section exists where useful.
- [ ] `CHANGELOG.md` updated under `[Unreleased]`.
- [ ] `markdownlint` passes locally.
