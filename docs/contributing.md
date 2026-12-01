# Contributing

Contributions are welcome. The authoritative contribution guide is
[`CONTRIBUTING.md`](https://github.com/aineurog/unified-trading-execution/blob/main/CONTRIBUTING.md)
in the repository. This page summarizes the essentials.

## Setup

1. Clone the repository.
2. Install uv.
3. Run `uv sync` in the repository root. This installs every workspace package
   and the development tools.
4. Install the git hooks with `uv run pre-commit install`.

## Checks before a pull request

```bash
uv run pytest
uv run ruff check
uv run ruff format --check
uv run mypy
uv run lint-imports
```

The hooks run linting and formatting automatically on commit.

## Code standards

- **Adapter as translator.** Platform code contains no business logic, retry
  policy, or risk decisions.
- **One source of truth.** Each piece of logic exists once, in core.
- **Fail loud.** Never silently swallow an error or approximate an unsupported
  feature.
- **Frozen data.** Public types are frozen dataclasses with `slots=True` where
  possible.
- **Decimal everywhere.** Quantities and prices are `Decimal`, never `float`.
- **UTC timestamps.** All timestamps are UTC with a time zone.

## Layering

Two rules are enforced by import contracts:

- Core never imports an adapter.
- Adapters never import each other.

When adding a venue, place it under
`unified_trading_execution/<venue>` and depend only on core and the vendor SDK.

## Tests

- Unit tests run against the public mock adapter with no network access.
- Integration tests live in each adapter's `tests/<adapter>_integration/` and
  need sandbox or testnet credentials. See `.env.example` for the variables.

## Documentation

The site is built with MkDocs Material and mkdocstrings. Adapter classes,
configs, and convenience engines are documented in the source docstrings that
the API reference and platform guides render. When you change a public
signature, update its docstring and the matching guide.

```bash
uv run mkdocs serve
uv run mkdocs build --strict
```

## Reporting issues and pull requests

Open an issue that states the adapter, the version, a minimal reproduction, and
the relevant logs with credentials removed. Keep pull requests focused on one
change, include tests, and pass the checks above.
