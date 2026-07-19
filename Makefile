# Spark Engineering Handbook — developer commands.
# Run `make help` for the list. These mirror what CI runs (.github/workflows).

.PHONY: help install serve build lint check-links check clean

help:
	@echo "Targets:"
	@echo "  install      Install docs tooling (mkdocs-material, mike)"
	@echo "  serve        Live preview with search at http://127.0.0.1:8000"
	@echo "  build        Build the static site into ./site (strict)"
	@echo "  lint         Run markdownlint over all Markdown"
	@echo "  check-links  Validate internal links and heading anchors"
	@echo "  check        Run lint + check-links + build (what CI runs)"
	@echo "  clean        Remove the built site"

install:
	pip install -r requirements.txt

serve:
	mkdocs serve

build:
	mkdocs build --clean --strict

lint:
	npx --yes markdownlint-cli2

check-links:
	python3 scripts/check_links.py

check: lint check-links build

clean:
	rm -rf site
