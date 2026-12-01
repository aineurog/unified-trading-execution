# FAQ and troubleshooting

## Installation and imports

**`ModuleNotFoundError` when importing an adapter.**
Adapter subpackages import their vendor SDK when they load. Install the matching
extra, for example `pip install "unified-trading-execution[binance]"`. See
[Installation](installation.md).

**MetaTrader 5 will not install.**
The `MetaTrader5` package is Windows only. The `metatrader` extra has no effect
on other platforms, and the adapter cannot run there.

**cTrader does not work.**
The cTrader adapter is a stub in development. See its
[status page](platforms/ctrader.md).

## Building instruments and orders

**`ValueError: multiplier is required for FUTURES` (or `OPTION`).**
Futures and options need a contract size. Add `multiplier`, for example
`multiplier=1`, to the `Instrument`. See
[Instruments and orders](concepts/instruments-and-orders.md).

**`ValueError: quote_currency is required for SPOT` or `perpetual FUTURES`.**
Spot, forex, and perpetual futures are pairs and need a counter currency. Set
`quote_currency`, for example `"USDT"`.

**`ValueError` on `str(instrument)`.**
Only spot, forex, and perpetual pairs have a `BASE/QUOTE` shorthand. Dated
futures, options, and other instruments must be handled through their fields.

**A type checker complains about passing `int` or `float` for quantity or
price.**
Numeric values are coerced to `Decimal` at construction, but the annotation is
`Decimal`. Pass `Decimal(...)` to satisfy the type checker.

## Risk checks and halts

**`InvalidSymbolError` on a valid instrument.**
The symbol chain also covers size and price bounds. Check `min_qty`, `max_qty`,
`qty_precision`, `min_notional`, and your configured size and notional caps. A
`qty_precision` violation is a common cause.

**A warning says the price sanity check was skipped.**
No reference price was available, so the fat finger check was skipped rather
than blocking the order. Inject `get_reference_price` when constructing the
engine. See [Risk checks and halts](concepts/risk-and-halts.md).

**`InstrumentHaltedError` or `AccountHaltedError`.**
Reconciliation found a position or balance mismatch, or the engine restored a
persisted halt on connect. Read the halt events with `get_halt_events()`. Closing
orders remain allowed. In automatic mode a clean reconciliation clears the halt;
in manual mode call `clear_halt`.

**`DuplicateOrderIdError`.**
The `client_order_id` is already used. Let the engine generate one by leaving
`client_order_id` unset, or supply a unique id.

## State and reconciliation

**`StateStoreOwnershipError`.**
A state store is bound to one platform and account. You reused a store file for a
different platform or account. Use a separate file per account, or let the
engine derive one.

**Where is the database file?**
If you did not pass a store, it is at
`./unified_trading_execution_data/<platform>_<account>.db` relative to the
working directory. Read the exact path from `engine.state_store.path`.

**`get_positions` returns several entries for one instrument.**
On a hedging account each position leg is its own `Position` with its own
`position_id`. Use `get_net_position` for a single netted value.

**`ReconciliationError`.**
A reconciliation fetch failed for a reason other than "not supported". A
transient venue error aborts the pass rather than being treated as no drift.
Retry, and check the adapter connection.

## Trailing

**`TrailingNotSupportedError`.**
The adapter cannot express the requested trail and the request did not permit a
fallback. Check the instrument's trailing capability, or use
`TrailingMode.AUTO` to allow routing.

**`TrailingStateError` on attach.**
The instrument has no open position leg to trail, or a trailing state is already
active on that leg.

## Async and sync

**`SyncEngine` hangs or errors inside a running event loop.**
`SyncEngine` runs its own background loop thread. Do not call it from within an
already running asyncio loop (for example, some notebook or server contexts).
Use `Engine` there.

**What does shutdown do?**
`ashutdown()` (async) and `shutdown()` (sync) stop the reconciliation and
trailing workers before disconnecting the adapter, then reject further calls
with `EngineShutdownError`. `disconnect()` closes the venue connection but does
not stop the workers permanently.

## Reporting an issue

Include the adapter, the version, a minimal reproduction, and the relevant log
lines. Do not include credentials. See the
[contributing guide](contributing.md) for where to report.
