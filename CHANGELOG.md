# Changelog

All notable changes to the Unified Trading Execution project are documented in
this file. The format follows Keep a Changelog, and the project uses semantic
versioning once it reaches a stable API.

## [0.0.4] — 2026-12-01

### Added

- Documentation site built with MkDocs Material and published on Read the Docs.
  It includes an installation guide, a quickstart for the async and sync APIs,
  core concept pages, one guide per platform, worked examples, a FAQ, a
  contribution guide, and an API reference generated from source docstrings.
- Read the Docs build configuration and documentation requirements.
- Public docstrings for the state mirror accessors, the history accessors, and
  the engine properties, so the API reference documents them.

### Changed

- Package metadata now includes the project README, project URLs, classifiers,
  and keywords, so the PyPI page links to the documentation and the source.
- Version bumped to 0.0.4 across the workspace. PyPI metadata for 0.0.3 cannot
  be edited, so a new release is required to publish the updated description.

### Fixed

- README and example snippets now construct adapters with their config
  dataclass, import `Decimal` from the standard library, use the existing
  `get_positions` accessor, and pass `multiplier` for futures instruments.
- The Bybit and Hyperliquid guides now show perpetual futures with the required
  `multiplier`, and the Bybit account id default is corrected.
- cTrader is documented as in development with a status page instead of being
  presented as a working adapter.

## [0.0.3] — 2026-12-01

### Added

- Fill reconciliation now compares and corrects fills by venue execution id
  (`platform_fill_id`) instead of the client order id, so a trade filed under
  different client ids by the stream and REST paths is no longer reported as a
  false discrepancy. Superseded rows are removed by venue id.
- State stores are bound to one platform and one account. The engine resolves
  the account label and calls `bind_owner(platform_name, account_id)` before
  connecting the adapter. Reusing a bound store for another platform or account
  raises `StateStoreOwnershipError`.
- IBKR fills that carry no execution id now receive a deterministic
  `platform_fill_id`, so repeated snapshots update the same row.
- Binance Hedge Mode order support: a Futures order `position_id` in
  `{product}:{symbol}:{LONG|SHORT|BOTH}` form maps to the venue position side,
  reduce only closes are checked for the correct direction, and a venue
  position side rejection is reported with the exact leg the caller must set.
- Binance user streams reconnect after `listenKeyExpired`, log SDK error
  frames without ending the loop, and isolate malformed frames on recognized
  event types.
- `docs/platforms/binance.md`, a full platform guide covering products, setup,
  order operations, protection, trailing, Futures configuration, market data,
  reconciliation, and testing.

### Changed

- The engine cancels and gathers its reconciliation and trailing workers before
  disconnecting the adapter, so background work cannot reach a closed venue
  session during shutdown.
- Binance read paths map a timeout to `PlatformConnectionError`. Order
  mutations keep the raw `TimeoutError`, because the engine checks whether the
  order already exists before retrying and needs that distinction.
- Binance exchange metadata is loaded per product on demand instead of up
  front, and requests that run before the catalog loads no longer consume the
  observed rate limit budget.
- Binance cold connect loads the exchange metadata needed to resolve stored
  Futures configuration intent; a metadata failure now fails the connect
  instead of silently skipping the stored settings.

### Fixed

- Binance hedge leg closes omit `reduceOnly`, which the venue rejects on
  LONG and SHORT legs.
- Order level protection attachment honors an explicit `position_id` instead
  of resolving the leg again from stored positions.
- Binance zero balance wallets are omitted from snapshots, and the stream
  publishes a transition to zero only once. Connecting and reconciling no
  longer write hundreds of dust rows.
- COIN-M trailing omits `activatePrice` when activation is immediate, matching
  the venue's algo order contract.
- Windows test failures caused by path separator handling.
- Ruff formatting drift in branch files.
- CI now type checks the core sources only, which cover every adapter after
  the packaging move.

### API notes

- `StateStore.delete_fills_by_platform_fill_ids` and `StateStore.bind_owner`
  are abstract methods. Custom `StateStore` implementations must add them.
- `StateStoreOwnershipError` is exported from
  `unified_trading_execution.errors`.

## [0.0.2] — 2026-11-24

### Changed

- Published as one distribution, `unified-trading-execution`, instead of one
  package per adapter. The base install contains core only; adapters are
  installed through extras: `binance`, `bybit`, `ctrader`, `hyperliquid`,
  `ibkr`, `metatrader`, `all`, and `dev`.
- Adapter source ships inside the core distribution under
  `unified_trading_execution/<adapter>`. The `packages/adapter-*` projects are
  local test harnesses and are not uploaded.

## [0.0.1] — 2026-11-24

Initial development snapshot.

### Added

- Monorepo structure with a core package and adapter packages.
- Core type definitions: `Instrument`, `InstrumentSpec`, `UnifiedOrder`,
  `OrderResult`, `OrderRecord`, `FillRecord`, `Position`, `Balance`, and the
  shared enums.
- `Adapter` ABC, `StateStore` ABC, and the SQLite state store.
- Event bus and core event types.
- Common exception hierarchy.
- Risk pipeline, halt machinery, reconciliation loop, audit trail, and fill
  settlement handling.
- Trailing stop subsystem with native, synthetic, and ATR modes, state
  persistence, takeover checks, and restart recovery.
- Bybit adapter: spot, linear perpetuals, inverse perpetuals, native and
  synthetic trailing, leverage and position mode intent.
- MetaTrader 5 adapter: netting and hedging accounts, synthetic trailing,
  ticket scoped protection, and restart recovery.
- Binance adapter: Spot, USDⓈ-M, and COIN-M products, order lifecycle,
  position protection, trailing stops, account streams, and Futures
  configuration intent.
- IBKR, Hyperliquid, and cTrader adapters.
- Linting, formatting, strict type checking, and layering checks.
