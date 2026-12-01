# Contributing to Unified Trading Execution

## Getting started

1. Clone the repository.
2. Install uv (`curl -LsSf https://astral.sh/uv/install.sh | sh`).
3. Run `uv sync` in the repository root. This installs every workspace package
   and the development tools.
4. Install the git hooks with `uv run pre-commit install`.

## Project structure

This is a uv workspace monorepo.

- `packages/core/` — the published distribution, `unified-trading-execution`.
  It contains the portable types, engine, risk chain, state mirror, event bus,
  trailing subsystem, and the adapters under `unified_trading_execution/<venue>`.
- `packages/adapter-*/` — local development harnesses for each adapter. They are
  not uploaded to PyPI.
- `docs/` and `mkdocs.yml` — the documentation site.
- `examples/` — runnable example programs.

## Development workflow

1. Create a branch for your work.
2. Write code and tests.
3. Run the checks:

   ```bash
   uv run pytest
   uv run ruff check
   uv run ruff format --check
   uv run mypy
   uv run lint-imports
   ```

4. Commit. The pre-commit hooks run linting and formatting automatically.

## Code standards

- **Adapter as translator, not decision maker.** Platform specific code contains
  no business logic, retry policy, or risk decisions.
- **Single source of truth.** Any given piece of logic exists exactly once, in
  core.
- **Fail loud.** Never silently swallow errors or approximate unsupported
  features.
- Public types are frozen dataclasses with `slots=True` where possible.
- Quantities and prices are `Decimal`, never `float`.
- All timestamps are UTC with a time zone.
- Core never imports from an adapter package. Adapters never import each other.
  Both rules are enforced by import contracts.

## Testing

- Unit tests run against the public mock adapter with no network access.
- Integration tests live in each adapter's `tests/<adapter>_integration/` and
  need sandbox or testnet credentials. See `.env.example` for the variables.

## Documentation

The site is built with MkDocs Material and mkdocstrings:

```bash
uv run mkdocs serve
uv run mkdocs build --strict
```

When you change a public signature, update its docstring and the matching guide.
Adapter classes, configs, and convenience engines are documented through their
source docstrings and the platform guides.

## Branch and commit style

Keep commit messages plain and descriptive. Do not hyphenate compound words in
commit messages or repository prose, and do not add agent attribution lines to
commits.

## Questions

Open an issue at https://github.com/aineurog/unified-trading-execution/issues.
The documentation site at https://unified-trading-execution.readthedocs.io/
covers the architecture and the public API.
