# Changelog

All notable changes to the Unified Trading Execution project are documented in
this file. The format follows Keep a Changelog, and the project uses semantic
versioning once it reaches a stable API.

## [Unreleased]

### Added

- CCXT adapter breadth tier, shipped inside the core distribution behind a
  `ccxt` extra. The extra pins `ccxt==4.5.95`, and `all` includes it. A plain
  core install imports the adapter package without loading the vendor SDK.
- An exact profile allowlist with default deny. A client is constructed only
  for a reviewed profile; unknown, denied, suspended, stale, excluded, and
  native covered tuples are rejected before a vendor client is built.
- First slice for Kraken spot: market, limit, stop, and stop limit orders;
  client order ID round trip; instrument metadata; balances; open orders;
  fills; submission recovery; ticker and candle reads; and string based numeric
  fidelity.
- Second entry in the shipped allowlist for OKX linear swaps in the demo
  environment, net account mode, recorded as `certified` after passing demo
  conformance runs. Trigger orders route through the algo endpoint with an algo
  client order id; open orders page with the venue `after` cursor; recovery
  honours the seven day history window; and a fired trigger joins its fill
  through `linkedAlgoOrd`. Evidence lives at
  `packages/adapter-ccxt/certifications/okx-swap-linear.md`.
- Third entry in the shipped allowlist for Gate linear swaps on the venue
  testnet, net account mode, recorded as `sandbox_validated` after passing
  testnet conformance runs. Trigger orders route through `price_orders`; client
  order ids round trip through a reversible `t-` plus base64url `text` encoding;
  position legs derive identity from the venue `open_time`; open orders and
  history combine the regular and trigger spaces and page with `offset`/
  `limit`; and fills backfill through the settle scoped trades listing after a
  restart. Position protection and synthetic trailing are certified from the
  recorded `--protection` and `--trailing` runs. Streams certify order and fill
  channels while position and balance channels stay subscribed but publish
  nothing by design, and trigger orders are covered by REST reconcile only.
  Evidence lives at `packages/adapter-ccxt/certifications/gate-swap-linear.md`.
- Fourth entry in the shipped allowlist for BingX linear swaps in the demo
  environment, net account mode, recorded as `certified` after passing demo
  conformance runs. Regular and trigger orders share one order space and the
  venue derives the order type; a trigger fires into a child order that
  inherits the client order id and carries the `triggerOrderId` backlink;
  position identity is the real venue `positionId`; and fills join through
  the raw `trade/fillHistory` endpoint. Position protection uses owned reduce
  only market on trigger legs bound at the position level, and synthetic
  trailing is certified over that protection. The demo margin currency is VST,
  position stream deltas carry no position identity and stay REST
  authoritative, and the venue balance normalization strips the `USDT` alias
  the stream rows carry. Evidence lives at
  `packages/adapter-ccxt/certifications/bingx-swap-linear.md`.
- Fifth entry in the shipped allowlist for Derive linear swaps on the venue
  testnet, net account mode, recorded as `certified` after passing testnet
  conformance runs. Margin is held in per risk universe subaccounts: every
  private call is scoped to a `subaccount_id`, order placement resolves the
  subaccount covering the instrument's risk universe, and account wide reads
  fan out over every discovered subaccount. Trigger orders are limit orders
  carrying a trigger price and settle in place, so there is no market on
  trigger type; position identity is the derived `subaccount_id:symbol` leg
  id; and fills join through the order `label` echo. Position protection
  uses two owned reduce only trigger legs per position at mark basis, and
  synthetic trailing is certified over that protection. Position deltas
  carry no position identity and the balance channel is subaccount scoped
  with totals only, so both stay REST authoritative. Evidence lives at
  `packages/adapter-ccxt/certifications/derive-swap-linear.md`.
- Sixth entry in the shipped allowlist for Deribit linear swaps on the venue
  testnet, net account mode, recorded as `certified` after passing testnet
  conformance runs. Regular and trigger orders share one order space and the
  client order id travels in the venue `label` as a reversible 32 hex encoding;
  a resting trigger fires in place under its own order id and a cancelled
  untriggered trigger resolves through the trigger order history. Position
  identity is the synthesized `<symbol>:<side>` leg id, and fills join through
  the venue order id map built from the label echo. Position protection uses
  two owned reduce only market on trigger legs, and synthetic trailing ratchets
  the stop while preserving the take profit. The venue exposes no position
  stream, so positions stay REST authoritative while orders, fills, and
  balance stream. Evidence lives at
  `packages/adapter-ccxt/certifications/deribit-swap-linear.md`.
- A capability matrix that enables a feature only when the profile certifies
  it and the implementation serves it. Denied and stale profiles enable
  nothing, and no feature is inferred from CCXT `has` flags.
- A read only probe that reports market resolution, balances, positions, open
  orders, fills, and client ID evidence. It never writes, never places orders,
  and reports failures by exception type with a truncated venue message.
- Private streams behind `STREAMS` evidence. A profile that certifies them
  builds the client from `ccxt.pro` and supervises order, fill, balance, and
  position watches with per identity dedup, capped reconnect backoff, and a
  REST gap repair before the stream is announced as current. A profile without
  that evidence stays on REST and reports streams as unavailable; there is no
  silent polling fallback. A streamed order reuses the REST translator with the
  venue exchange id, so an OKX streamed order rejoins the dashed client id and
  raw status.
- OKX linear swaps in the demo environment now certify `STREAMS`. A recorded demo
  run proved order, cancel, fill, position, and balance delivery over `ccxt.pro`,
  and the capability matrix reports streams only while the supervisor runs.
- Position protection for OKX linear swaps in a net account, implemented as
  owned `conditional` and `oco` algo orders with `closeFraction="1"` and
  deterministic client ids derived from the position and its sides. Set, get,
  and clear are available; an unmentioned side keeps its price and trigger type;
  a flat position cancels owned protection without a replacement; and limit
  triggers are rejected before any venue call. Certified by the recorded
  `--protection` demo run, so the shipped OKX profile enables `PROTECTION`.
- Synthetic trailing over OKX owned protection, with no OKX specific trailing
  code. Core auto routing sends a trailing request to synthetic mode because no
  native position scoped trail is proven, writes the stop through the owned
  protection, and preserves a static take profit through the merge. A ratchet
  rewrites the stop and re-places the pair as an `oco`; `closeFraction="1"`
  closes the whole net leg, so a partial reduction leaves the stop valid. Native
  `move_order_stop` stays unsupported. Certified by the recorded `--trailing`
  demo run, so the matrix reports `TRAILING` now that the profile certifies both
  protection and trailing.
- CCXT error mapping into the core hierarchy, rate limit provenance tiers, and
  a test harness at `packages/adapter-ccxt`.
- A catalog inventory in `packages/adapter-ccxt/certifications/README.md` that
  classifies every exchange id in the pinned CCXT release, names the native
  covered tuples, and records the batch selection rules. Regression tests in
  `test_catalog_default_deny.py` prove that only the explicitly reviewed profile
  is enabled after a catalog addition or a version change that marks evidence
  stale.
- An operator run demo conformance harness at
  `packages/adapter-ccxt/conformance/okx_swap_linear_demo.py`. It is read only
  by default and, with `--execute`, places, reads back, recovers, and cancels an
  OKX demo regular limit order and trigger order. With `--streams` it also
  validates the private stream supervisor for the shipped profile. With
  `--protection` it opens one position and exercises position TP/SL set, get,
  preservation, and clear, then clears protection and closes the position. With
  `--trailing` it opens one position and exercises synthetic trailing from
  attach through a ratchet and a clear on cancel. Credentials are read from the
  environment and never printed.

### Changed

- The instrument multiplier is now an exact `Decimal` instead of an `int`.
  Integral values are unchanged, and a venue whose contract size is fractional,
  such as a Gate perpetual at `0.0001`, now maps instead of being skipped.
  Persisted multiplier columns are rebuilt as text in migration 013 so existing
  databases upgrade losslessly. Binance, Bybit, Hyperliquid, IBKR, MT5, and
  cTrader behavior is unchanged.
- The CCXT adapter now keeps each venue's divergences in one behavior module
  under `unified_trading_execution/ccxt/venues/`, resolved from a static map
  when the adapter is built. The generic mechanics stay in the adapter and the
  shared default, and the behavior match ignores the environment so a demo or
  sandbox variant reuses its venue. Order request, create reply, REST open
  order, stream, position, and fill translation are behavior hooks, so the
  adapter no longer selects a translator by exchange name. Kraken spot, OKX
  linear swap, and Bitget linear swap behavior, including the capability
  matrix, is unchanged.
- A venue behavior contract in `tests/contract/test_venue_behavior.py`
  parameterizes every mapped venue and fails when a declared capability is not
  implemented. Position protection set, get, clear, side preservation, and flat
  handling are proven for each behavior that declares it.
- The README, installation guide, platform index, and MkDocs navigation now
  cover the `ccxt` extra. A new CCXT guide documents configuration, the profile
  model, the venue behavior model, capability reporting, the probe, and the
  upgrade procedure.

### Fixed

- State store migration files now ship inside the wheel. The SQL files were
  omitted from the built package, so a wheel install had no schema to
  initialize.
- OKX protective order replacement now tolerates venue listing lag. A cancelled
  algo order can linger in the pending listing for a couple of seconds, which
  previously tripped the cancel confirmation and left the position without
  protection during a reprice. The confirmation window is wider, and the demo
  harness lets a freshly placed protection settle before it advances the
  synthetic tick.
- OKX set, reprice, and partial clear now validate every remaining trigger
  against a fresh quote before they cancel the current protection. A stop on the
  wrong side of the market, or a take profit on the same side, is refused with
  `InvalidOrderError` while the position keeps its existing orders, instead of
  cancelling first and then having the venue reject the replacement. The
  `--trailing` demo harness now derives its synthetic tick from the live price,
  so the ratchet stop stays below the market the venue checks.
- OKX streamed orders reuse the REST translator with the venue identity, so the
  32 character client id is rewritten to the dashed UUID and the raw `state`
  drives the status instead of being read from an absent CCXT field.
- OKX fills and orders history pagination now caps `maxEntriesPerRequest` at
  100. CCXT's dynamic pagination defaults to 1000 entries per request, and the
  OKX history endpoints reject that with `51000` (parameter limit error), so
  fills reads failed on a live demo account.

### Notes

- No shipped CCXT profile is enabled for live funds. Kraken spot is a
  `candidate`, so the adapter refuses to connect with the default registry
  until review promotes it. Kraken advertises no sandbox or demo environment
  at the pinned CCXT release, so promotion needs a documented live test with
  minimal funds or a substitute venue.
- OKX linear swaps are usable in the demo environment, in net account mode only,
  at `certified`, signed off on the recorded runs in
  `packages/adapter-ccxt/certifications/okx-swap-linear.md`. A live profile is
  not shipped and needs its own review.
- Position protection and synthetic trailing are certified for OKX linear swaps
  in a net account by the recorded `--protection` and `--trailing` runs, so the
  shipped OKX profile enables both in the capability matrix. Every other
  reviewed profile raises `NotImplementedError` instead of reporting a false
  absence. Native position scoped trailing is unsupported.
- Private streams are implemented, and the OKX demo profile certifies `STREAMS`
  after the recorded demo run. Other shipped profiles keep streams unavailable,
  and streams never downgrade silently to polling.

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
