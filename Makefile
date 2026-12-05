# Targets

## Install Python Dependencies
.PHONY: reqs
reqs:
	uv sync --group dev

## Delete all compiled Python files
.PHONY: clean
clean:
	find . -type f -name "*.py[co]" -delete
	find . -type d -name "__pycache__" -delete
	rm -rf ./README.quarto_ipynb

## Fix code using ruff
.PHONY: fix
fix:
	uv run ruff check --select I --fix
	uv run ruff check --fix
	uv run ruff format

## Run pytests
.PHONY: test
test:
	uv run pytest


## Render README from README.qmd
.PHONY: readme
readme:
	uv run quarto render README.qmd

## Run nox
.PHONY: nox
nox:
	uv run nox

## Build package
.PHONY: build
build:
	uv build

## Install showstats from TestPyPI
.PHONY: test-inst
test-inst:
	uv pip install -i https://test.pypi.org/simple/ showstats

# Self Documenting Commands #
.DEFAULT_GOAL := help

define PRINT_HELP_PYSCRIPT
import re, sys; \
lines = '\n'.join([line for line in sys.stdin]); \
matches = re.findall(r'\n## (.*)\n[\s\S]+?\n([a-zA-Z_-]+):', lines); \
print('Available rules:\n'); \
print('\n'.join(['{:25}{}'.format(*reversed(match)) for match in matches]))
endef
export PRINT_HELP_PYSCRIPT

.PHONY: help
help:
	@python -c "$$PRINT_HELP_PYSCRIPT" < $(MAKEFILE_LIST)
