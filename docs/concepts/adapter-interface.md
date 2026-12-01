# The adapter interface

An adapter is a translator. It receives already validated canonical requests
from the engine, calls the venue, and translates the response back. It contains
no business logic, retry policy, or risk decisions. Every failure that crosses
the adapter boundary is translated into the shared exception hierarchy.

Adapters extend `unified_trading_execution.Adapter`.

## Identification and account

| Member | Purpose |
| --- | --- |
| `platform_name` | Short identifier such as `"bybit"` or `"binance"`. |
| `account_id` | The configured account label. |
| `resolve_account_id()` | Returns the canonical identity used to key the state store. Public methods default to `account_id`; Bybit, for example, resolves the venue `uid` so two accounts never share one state file. |

## Connection lifecycle

| Member | Purpose |
| --- | --- |
| `connect()` | Opens the REST session and any stream connections. Publishes a connection state event on success. |
| `disconnect()` | Closes all connections and publishes a disconnect event. |
| `is_connected` | Whether connections are currently established. |

## Required operations

Every adapter implements these:

| Method | Purpose |
| --- | --- |
| `place_order(order)` | Submit a fully validated `UnifiedOrder`. Uses native TP/SL attachment when the venue supports it; raises `UnsupportedOrderTypeError` rather than approximating. |
| `modify_order(modification)` | Submit an `OrderModification`. |
| `cancel_order(client_order_id)` | Cancel an order. Raises `OrderNotFoundError` if the venue does not know it. |
| `get_order_by_client_id(client_order_id)` | Query one order. Returns `None` when absent. |
| `fetch_instrument_spec(instrument)` | Fetch trading rules. Raises `InvalidSymbolError` for an untradable instrument. |
| `supported_order_types()` | The set of order types the adapter supports. Must include `MARKET`, `LIMIT`, `STOP`, and `STOP_LIMIT`. |
| `get_rate_limits()` | Current rate limit state, used by the throttling validator. |

## Optional capabilities

These methods raise `NotImplementedError` by default. An adapter overrides only
those it can honour, and the engine and trailing manager check capability before
calling them.

| Area | Methods |
| --- | --- |
| Market data | `fetch_ticker`, `fetch_candles` |
| Position protection | `modify_position_tpsl`, `get_position_tpsl`, `clear_position_tpsl` |
| Native trailing | `place_trailing_stop`, `cancel_trailing_stop`, `get_trailing_stop`, `get_position_trailing_stop` |
| Reconciliation data | `fetch_positions`, `fetch_balances`, `fetch_open_orders`, `fetch_fills` |
| Intent persistence | `reconcile_user_intent`, plus the adapter config keyspace |

An adapter advertises what it can do through three capability objects, each
with a default that reports full lack of support:

- `position_protection_capability(instrument)` — which TP/SL sides can be set
  and cleared, whether it preserves unmentioned sides, and which trigger bases
  it honours.
- `trailing_capability(instrument)` — which offset types, bases, and
  activations a native trail can express.
- `market_data_capability(instrument)` — which ticker bases and candle
  timeframes are served, and whether ticker data streams.

## Events and the state store

An adapter publishes translated events to the `EventBus` — fills, position and
balance updates, order status changes, ticker updates, connection state changes,
and account changes. Core consumes those events to update the state mirror. The
adapter does not write the mirror itself.

The one exception is `attach_state_store`, which gives an adapter access to its
own intent keyspace (for example, persisted leverage and margin mode). It is
never used for the mirror.

## Error translation

Adapters translate venue errors into the shared errors, so callers can handle
failures the same way on every platform:

- `InvalidSymbolError`, and `MarketClosedError` for a closed market.
- `InsufficientBalanceError`.
- `RateLimitError`.
- `OrderNotFoundError`.
- `InvalidOrderError` and `UnsupportedOrderTypeError`.
- `PlatformConnectionError` for transport failures.
- `PlatformError` for anything the venue reports that has no more specific type.

Read paths map a timeout to `PlatformConnectionError`. Order mutations keep the
raw `TimeoutError`, because the engine checks whether the order already reached
the venue before retrying.

## Writing an adapter

To add a venue, implement the required members, translate errors, publish
events on connect, disconnect, fills, position and balance changes, and add the
module under `unified_trading_execution/<venue>`. Keep it free of business
logic. The import contracts prevent an adapter from importing core internals it
should not reach, or another adapter. See the
[contributing guide](../contributing.md).
