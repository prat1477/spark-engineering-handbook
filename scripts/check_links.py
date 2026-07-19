#!/usr/bin/env python3
"""Validate internal Markdown links and heading anchors across the handbook.

What it checks, for every ``*.md`` file (excluding IGNORE_DIRS):

* Relative file links resolve to a file that exists.
* Anchor links (``page.md#anchor`` and in-page ``#anchor``) point at a real
  heading, using GitHub's slug rules.

What it deliberately ignores:

* External links (``http``/``https``/``mailto``).
* Fenced code blocks and inline code spans — these hold *illustrative* link
  examples, not real links.
* Files under ``templates/`` — template links are written to resolve from the
  page's *future* location, not from ``templates/`` itself.

Exit code is non-zero if any problem is found, so CI can gate on it.
Run:  python3 scripts/check_links.py
"""

from __future__ import annotations

import os
import re
import sys
from collections import defaultdict

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
IGNORE_DIRS = {".git", "site", "node_modules", ".venv", "venv", "templates"}

LINK_RE = re.compile(r"\[[^\]]*\]\(([^)]+)\)")
HEADING_RE = re.compile(r"^(#{1,6})\s+(.*?)\s*$")
INLINE_CODE_RE = re.compile(r"`+[^`]*`+")


def markdown_files() -> list[str]:
    found = []
    for dirpath, dirnames, filenames in os.walk(ROOT):
        dirnames[:] = [d for d in dirnames if d not in IGNORE_DIRS]
        for name in filenames:
            if name.endswith(".md"):
                found.append(os.path.join(dirpath, name))
    return sorted(found)


def strip_code(lines: list[str]) -> list[str]:
    """Blank out fenced code blocks and inline code spans."""
    out = []
    in_fence = False
    for line in lines:
        if line.lstrip().startswith("```"):
            in_fence = not in_fence
            out.append("")
            continue
        out.append("" if in_fence else INLINE_CODE_RE.sub("", line))
    return out


def github_slug(text: str) -> str:
    text = text.strip().lower()
    text = re.sub(r"[^\w\s-]", "", text)   # drop punctuation (keeps hyphens)
    return text.replace(" ", "-")          # spaces -> hyphens (may double up)


def anchors_for(path: str, cache: dict[str, set[str]]) -> set[str]:
    if path in cache:
        return cache[path]
    slugs: set[str] = set()
    counts: dict[str, int] = defaultdict(int)
    try:
        with open(path, encoding="utf-8") as fh:
            for line in strip_code(fh.readlines()):
                m = HEADING_RE.match(line)
                if not m:
                    continue
                base = github_slug(m.group(2))
                # GitHub disambiguates repeated headings with -1, -2, ...
                slug = base if counts[base] == 0 else f"{base}-{counts[base]}"
                counts[base] += 1
                slugs.add(slug)
    except OSError:
        pass
    cache[path] = slugs
    return slugs


def main() -> int:
    problems: list[str] = []
    anchor_cache: dict[str, set[str]] = {}

    for path in markdown_files():
        rel = os.path.relpath(path, ROOT)
        with open(path, encoding="utf-8") as fh:
            raw = fh.readlines()
        for lineno, line in enumerate(strip_code(raw), start=1):
            for target in LINK_RE.findall(line):
                target = target.strip()
                if target.startswith(("http://", "https://", "mailto:")):
                    continue
                file_part, _, frag = target.partition("#")

                if file_part == "":  # in-page anchor
                    if frag and frag.lower() not in anchors_for(path, anchor_cache):
                        problems.append(f"{rel}:{lineno}  missing anchor #{frag}")
                    continue

                dest = os.path.normpath(os.path.join(os.path.dirname(path), file_part))
                if not os.path.exists(dest):
                    problems.append(f"{rel}:{lineno}  broken link -> {target}")
                    continue
                if frag and dest.endswith(".md"):
                    if frag.lower() not in anchors_for(dest, anchor_cache):
                        problems.append(f"{rel}:{lineno}  missing anchor -> {target}")

    if problems:
        print(f"FAIL: {len(problems)} link/anchor problem(s):")
        for p in problems:
            print(f"  {p}")
        return 1

    print("OK: all internal links and anchors resolve.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
