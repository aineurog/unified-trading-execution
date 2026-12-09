# Binance Adapter

The Binance adapter provides a unified interface for trading on Binance: Spot,
USDⓈ-M Futures, and COIN-M Futures. It implements the `Adapter` ABC,
translating REST payloads, user streams, error codes, and symbol spelling into
the engine's canonical types, so your trading logic never needs to know which
Binance product it is talking to.

## What is covered

| Market | `BinanceProduct` | Example symbols |
|---|---|---|
| Spot | `SPOT` | BTCUSDT, ETHUSDT, SOLUSDT |
| USDⓈ-M Futures (perpetual and dated) | `USD_M` | BTCUSDT, ETHUSDT, BTCUSDT_250926 |
| COIN-M Futures (perpetual and dated) | `COIN_M` | BTCUSD_PERP, BTCUSD_250926 |

Options, margin trading, portfolio margin, and Binance US endpoints are not
supported. Spot order modification and conditional order modification are not
supported either.

## Credentials and setup

You need an API key and secret from Binance. For development, use Testnet or
Demo Trading. Neither sandbox touches real funds.

1. For live trading, open **API Management** in your Binance account and create
   a key with Spot and Futures permissions. Restrict it to your own IP address.
2. For Spot Testnet, sign in at
   [testnet.binance.vision](https://testnet.binance.vision) and create a key
   there.
3. For Futures Testnet, sign in at
   [testnet.binancefuture.com](https://testnet.binancefuture.com) and create a
   key there.
4. Demo Trading keys are issued from the Binance trading interface after you
   activate Demo Trading.

The adapter uses the same `testnet=True` flag for both Spot and Futures
Testnet. `demo=True` selects Demo Trading. The two flags are mutually
exclusive. When both are `False`, the adapter connects to production (live)
endpoints, which is why both default to `False` to match the pinned SDK.

### The `BinanceConfig` dataclass

All configuration goes through an immutable `BinanceConfig` instance:

```python
from unified_trading_execution.binance import BinanceConfig

config = BinanceConfig(
    api_key="your-api-key",
    api_secret="your-api-secret",
    testnet=True,
    account_id="binance-main",
)
```

| Field | Type | Default | Notes |
|---|---|---|---|
| `api_key` | `str` | *(required)* | Binance API key |
| `api_secret` | `str` | *(required)* | Binance API secret |
| `testnet` | `bool` | `False` | Selects Testnet endpoints |
| `demo` | `bool` | `False` | Selects Demo Trading endpoints. Cannot be combined with `testnet` |
| `account_id` | `str \| None` | `None` | Local account label. When omitted, a stable label is derived from the API key digest, never from the key itself |
| `instrument_spec_cache_ttl` | `float \| None` | `86400.0` | Seconds before a cached `InstrumentSpec` is parsed again. `None` caches indefinitely |

`BinanceConfig` redacts both credentials from its representation.

### Quickstart

<table>
<tr><th>Async</th><th>Sync</th></tr>
<tr>
<td>

```python
import asyncio

from unified_trading_execution.binance import BinanceEngine, BinanceConfig
from unified_trading_execution.types.enums import (
    AssetClass, OrderSide, OrderType, TimeInForce,
)
from unified_trading_execution.types.instrument import Instrument
from unified_trading_execution.types.order import UnifiedOrder

async def main():
    engine = BinanceEngine(BinanceConfig(
        api_key="...", api_secret="...", testnet=True,
    ))
    await engine.connect()

    btc = Instrument(
        symbol="BTC",
        quote_currency="USDT",
        asset_class=AssetClass.SPOT,
    )
    await engine.fetch_instrument_spec(btc)

    result = await engine.place_order(UnifiedOrder(
        instrument=btc,
        order_type=OrderType.LIMIT,
        side=OrderSide.BUY,
        quantity=0.001,
        price=50000,
        time_in_force=TimeInForce.GTC,
    ))
    print(f"Order {result.client_order_id} -> {result.status.value}")

    await engine.ashutdown()

asyncio.run(main())
```

</td>
<td>

```python
from unified_trading_execution.binance import (
    BinanceConfig, SyncBinanceEngine,
)
from unified_trading_execution.types.enums import (
    AssetClass, OrderSide, OrderType, TimeInForce,
)
from unified_trading_execution.types.instrument import Instrument
from unified_trading_execution.types.order import UnifiedOrder

engine = SyncBinanceEngine(BinanceConfig(
    api_key="...", api_secret="...", testnet=True,
))
engine.connect()

btc = Instrument(
    symbol="BTC",
    quote_currency="USDT",
    asset_class=AssetClass.SPOT,
)
engine.fetch_instrument_spec(btc)

result = engine.place_order(UnifiedOrder(
    instrument=btc,
    order_type=OrderType.LIMIT,
    side=OrderSide.BUY,
    quantity=0.001,
    price=50000,
    time_in_force=TimeInForce.GTC,
))
print(f"Order {result.client_order_id} -> {result.status.value}")

engine.shutdown()
```

</td>
</tr>
</table>

`BinanceEngine` and `SyncBinanceEngine` combine the engine and adapter into a
single object. Construct one with a `BinanceConfig`, call any method, and the
call reaches the adapter through the engine's risk pipeline. Numeric inputs
(`quantity`, `price`, `stop_price`) accept plain numbers or strings, as they do
on every platform.

If you need direct access to the raw adapter, see
[advanced usage](#advanced-usage).

## Connection lifecycle

### `connect()`

`connect()` creates the REST client for the selected environment and verifies
that all three REST endpoint families — Spot, USDⓈ-M, and COIN-M — resolve to
that environment. If any URL points at the wrong host, or if client creation
fails, the partially created client is closed and `PlatformConnectionError` is
raised. The adapter never retains a client it has not verified.

After verification, `connect()` starts the private account streams for each
product, reapplies any stored Futures configuration intent (see
[Futures configuration](#futures-configuration)), and publishes
`ConnectionStateEvent(connected=True)`.

```python
# Async
await engine.connect()
assert engine.adapter.is_connected

# Sync
engine.connect()
assert engine.adapter.is_connected
```

`connect()` is idempotent, and concurrent calls collapse into one client
creation. `is_connected` becomes `True` only when the REST client is active and
all three private streams report ready.

### `disconnect()`

Closes the private streams, closes the REST client, clears the order reference
caches, and publishes `ConnectionStateEvent(connected=False)`.

```python
await engine.disconnect()  # or engine.disconnect() in sync code
```

If the venue refuses to close the transport, the adapter publishes the
disconnected state, keeps the client object, and raises
`PlatformConnectionError`. A later `disconnect()` retries the close.
`disconnect()` is idempotent.

### `ashutdown()` / `shutdown()`

Ordered teardown: the engine cancels its reconciliation and trailing workers
before disconnecting the adapter, flushes audit records, and closes the state
store. After shutdown the engine is permanently unusable.

```python
await engine.ashutdown()  # or engine.shutdown() in sync code
```

### Stream recovery

Binance drops user streams on occasion, particularly on Demo Trading. The
adapter treats a dropped stream as expected and reconnects with bounded
exponential backoff. A `listenKeyExpired` control frame triggers an immediate
reconnect. SDK `error` frames are logged at `warning` level without ending the
loop, and malformed frames on recognized event types are logged rather than
raised, so one bad message cannot stop the stream.

Final order and fill events are deduplicated in memory, so a reconnect that
replays recent updates does not publish a duplicate terminal event.

## Products, symbols, and instrument metadata

`BinanceProduct` identifies the product family, and `product_for_instrument`
resolves it from explicit canonical fields. The resolution never guesses.
Construct `Instrument` values like this:

| Product | Construction |
|---|---|
| Spot | `Instrument(symbol="BTC", quote_currency="USDT", asset_class=AssetClass.SPOT)` |
| USDⓈ-M | `Instrument(symbol="BTC", quote_currency="USDT", asset_class=AssetClass.FUTURES, currency="USDT", multiplier=1)` |
| COIN-M | `Instrument(symbol="BTC", quote_currency="USD", asset_class=AssetClass.FUTURES, currency="BTC", multiplier=1)` |

For USDⓈ-M, `currency` equals the quote asset. For COIN-M, `currency` equals
the base asset, which is also the margin asset, and the quote is `USD`. Dated
contracts set `expiry`; perpetuals leave it unset. `multiplier` is required by
the canonical type for every future, and the adapter reads the real COIN-M
contract size from venue metadata rather than trusting the input. A fractional
contract size is kept exactly.

A supplied `platform_symbol` is authoritative and is used verbatim. That is the
escape hatch for symbols whose canonical spelling is ambiguous, for example a
dated contract such as `BTCUSD_250926`. Without it, the adapter resolves the
pair against the venue catalog and requires exactly one matching row.

`fetch_instrument_spec` returns the trading rules for one instrument:

```python
spec = engine.fetch_instrument_spec(btc)
# InstrumentSpec(tick_size=..., lot_size=..., min_qty=..., max_qty=...,
#                min_notional=..., price_precision=..., qty_precision=...,
#                max_leverage=...)
```

Specs are cached per instrument for `instrument_spec_cache_ttl` seconds. When
the authenticated client is available, `max_leverage` is filled from the signed
leverage brackets.

## Order operations

Orders go through the engine's risk pipeline before reaching Binance. Use
`engine.place_order()`, not `adapter.place_order()`.

### Supported order types

| Order type | Spot | USDⓈ-M | COIN-M | Notes |
|---|---|---|---|---|
| `MARKET` | Yes | Yes | Yes | |
| `LIMIT` | Yes | Yes | Yes | Requires `price` |
| `STOP` | Yes | Yes | Yes | Futures conditionals use the algo order endpoints |
| `STOP_LIMIT` | Yes | Yes | Yes | Requires `price` and `stop_price`; Futures conditionals use the algo order endpoints |

`TimeInForce.GTC`, `IOC`, and `FOK` are supported. `TimeInForce.DAY` raises
`UnsupportedOrderTypeError` because Binance has no matching instruction.

### Placing an order

```python
# Spot market buy
result = engine.place_order(UnifiedOrder(
    instrument=btc_spot,
    order_type=OrderType.MARKET,
    side=OrderSide.BUY,
    quantity=0.001,
    time_in_force=TimeInForce.GTC,
))

# Futures limit sell
result = engine.place_order(UnifiedOrder(
    instrument=btc_usdm,
    order_type=OrderType.LIMIT,
    side=OrderSide.SELL,
    quantity=0.001,
    price=70000,
    time_in_force=TimeInForce.GTC,
))
```

The engine generates a UUID7 `client_order_id` if you do not supply one.
Binance accepts IDs of 1 to 36 characters using letters, digits, `-`, `_`,
`.`, `:`, or `/`. A valid ID is sent unchanged; an ID outside those limits is
rejected with `InvalidOrderError` instead of being rewritten. That keeps the
ID you submitted the same ID you can query later.

### Hedge mode and position legs

In Binance Hedge Mode, every Futures order must name the leg it targets. Set
`position_id` on the `UnifiedOrder` using the same leg format the adapter uses
everywhere else:

```
{product}:{symbol}:{LONG|SHORT|BOTH}
```

| Mode | `position_id` example |
|---|---|
| One way (BOTH) | `usd_m:BTCUSDT:BOTH` |
| Hedge long | `usd_m:BTCUSDT:LONG` |
| Hedge short | `coin_m:BTCUSD_PERP:SHORT` |

The adapter maps the last part to Binance's `positionSide`. `side` remains the
order direction. In Hedge Mode a reduce only close must point the opposite way
from the leg: a LONG leg uses `SELL`, a SHORT leg uses `BUY`. The adapter
validates this before sending the order:

```python
from unified_trading_execution.types.order import UnifiedOrder

result = engine.place_order(UnifiedOrder(
    instrument=btc_usdm,
    order_type=OrderType.MARKET,
    side=OrderSide.SELL,          # closing a LONG leg
    quantity=0.001,
    position_id="usd_m:BTCUSDT:LONG",
    reduce_only=True,
))
```

For LONG and SHORT legs the adapter omits Binance's `reduceOnly` flag, because
the venue rejects it there; the leg and direction already express the intent.
Orders with no `position_id`, or with `position_id` ending in `BOTH`, keep the
`reduceOnly` flag.

If you send an order without `position_id` while the account is in Hedge Mode,
Binance rejects it with code -4061 or -1102. The adapter raises
`InvalidOrderError` with a message telling you to set
`'{product}:{symbol}:LONG'` or `'{product}:{symbol}:SHORT'`. Spot does not
support `reduce_only` at all; that combination raises
`UnsupportedOrderTypeError`.

### Attaching take profit and stop loss to an order

Order level `take_profit` and `stop_loss` attachments are supported only on
Futures `MARKET` entries. The adapter waits for the synchronous fill, resolves
the resulting position leg, and attaches mark basis position protection to that
leg. If the fill is not synchronous, or no leg remains after the fill, the call
fails and explains why. Spot, `LIMIT`, `STOP`, `STOP_LIMIT`, and `reduce_only`
attachments are rejected.

When a filled placement response omits its average fill price, the adapter
queries the order by its Binance order ID and requires the query to supply the
average. It does not guess the price.

### Position level take profit and stop loss

Futures position protection is separate from order attachments. Binance has no
field that attaches TP/SL to a position, so the adapter stores each side as a
conditional algo order with a deterministic client ID:

```python
from unified_trading_execution.trailing import TrailingBasis
from unified_trading_execution.types.order import TpSlAttachment

await engine.modify_position_tpsl(
    btc_usdm,
    "usd_m:BTCUSDT:LONG",
    take_profit=TpSlAttachment(trigger_price=75000),
    stop_loss=TpSlAttachment(trigger_price=60000),
    trigger_basis=TrailingBasis.MARK,
)

take_profit, stop_loss = await engine.get_position_tpsl(
    btc_usdm, "usd_m:BTCUSDT:LONG",
)

await engine.clear_position_tpsl(
    btc_usdm,
    "usd_m:BTCUSDT:LONG",
    stop_loss=True,
)
```

- Writes preserve the side you did not mention. Replacing one side leaves the
  other working.
- `trigger_basis=TrailingBasis.LAST` maps to `CONTRACT_PRICE`; `MARK` maps to
  `MARK_PRICE`. An unset basis uses the venue default.
- `trigger_price` and `limit_price` must align to the symbol's `tickSize`.
  Misaligned values raise `InvalidOrderError` before any venue call.
- Repricing a side cancels and places, so there is a short gap with no order
  working on that side. `reprice_gap` is `True` for this capability.
- Reads return only orders this adapter owns, identified by their
  deterministic client ID. TP/SL placed outside the adapter is not visible.
- `clear_position_tpsl` works even when the leg is flat, because the protection
  orders are separate venue orders.
- COIN-M protection uses the signed `/dapi/v1/algoOrder` transport because the
  pinned SDK has no public COIN-M algo wrapper. Older COIN-M regular order
  protection is still readable and is cancelled when that side is replaced or
  cleared; new protection never uses the regular order endpoint.

### Reduce only

Set `reduce_only=True` to place an order that only reduces an existing
position. Spot rejects it, and it cannot be combined with order level TP/SL
attachments. In Hedge Mode follow the side rule described above.

### Modifying an order

```python
from unified_trading_execution.types.order import OrderModification

updated = engine.modify_order(OrderModification(
    client_order_id=result.client_order_id,
    price=65500,
    quantity=0.002,
))
```

USDⓈ-M and COIN-M `LIMIT` orders can be modified by price, quantity, or both.
Spot order modification and conditional order modification are not supported
and raise `UnsupportedOrderTypeError`.

### Cancelling and querying an order

```python
cancelled = engine.cancel_order(result.client_order_id)

order = engine.get_order(result.client_order_id)
if order is None:
    print("Order not found")
else:
    print(f"Status: {order.status.value}, filled: {order.filled_quantity}")
```

`get_order` uses the adapter's order routing references, which are restored
from persisted `OrderRecord` entries and refreshed from live open order
snapshots. Terminal and disconnected references are evicted, so the cache does
not grow without limit.

## Trailing stops

`engine.trailing` attaches a protective stop to one position leg and keeps it
tightening as the market moves in the position's favour. `TrailingMode.AUTO`
uses Binance's native trailing stop when the request matches the venue's native
capability and falls back to synthetic protection otherwise.

```python
from decimal import Decimal

from unified_trading_execution.trailing import (
    TrailingOffsetType,
    TrailingRequest,
    TrailingSpec,
)

state = await engine.trailing.attach(
    TrailingRequest(
        btc_usdm,
        TrailingSpec(
            offset_type=TrailingOffsetType.PERCENT,
            offset=Decimal("2"),      # 2 percent
        ),
        position_id="usd_m:BTCUSDT:LONG",
    )
)
print(state.mode.value, state.phase.value)

await engine.trailing.cancel(state.trailing_id, clear_protection=True)

active = await engine.trailing.list(active_only=True)
current = await engine.trailing.get(state.trailing_id)
```

The sync `SyncBinanceEngine` exposes the same `trailing` surface without
`await`.

### Position leg ids

Binance trails are position state, not standalone orders. Use the
`{product}:{symbol}:{LONG|SHORT|BOTH}` form, and pass it whenever a symbol can
have more than one leg:

| Mode | `position_id` example |
|---|---|
| One way (BOTH) | `usd_m:BTCUSDT:BOTH` |
| Hedge long | `usd_m:BTCUSDT:LONG` |
| Hedge short | `usd_m:BTCUSDT:SHORT` |
| COIN-M hedge long | `coin_m:BTCUSD_PERP:LONG` |

### Native versus synthetic

| Request | Execution |
|---|---|
| `PERCENT` offset between 0.1 and 10, `LAST` or `MARK` basis, immediate or price activation | Native `TRAILING_STOP_MARKET` algo order on the leg |
| Price or ATR offset, step, initial stop, take profit | Synthetic protection managed by the engine |
| Spot | Unsupported natively, so `AUTO` falls back to synthetic |

Native trails use Binance's `callbackRate` for the percent distance and are
position scoped. They carry deterministic `trl-` client algo IDs, are reduce
only, and stay out of the ordinary order mirror, so they never appear as
phantom orders. Placing over an existing trail cancels and replaces it. Trail
orders placed outside the adapter on the same leg are detected for takeover,
the same way external position protection is.

On COIN-M the adapter calls the SDK's own signed
`_request_futures_coin_api` transport for `/dapi/v1/algoOrder`, because the
pinned library has no public COIN-M algo wrapper. Signing, session handling,
and rate limit accounting are identical to every other COIN-M call.

Spot reports native trailing as unsupported. `TrailingMode.AUTO` therefore uses
synthetic position protection there. Synthetic trailing keeps a normal
position stop on the target leg; the engine's polling worker samples the
resolved basis, tightens the stop on favourable moves, never loosens it on
adverse moves, carries it through partial closes, and clears it when the
position reaches zero.

## Futures configuration

The adapter manages leverage and margin mode per Futures product symbol, and
position mode for the whole account, as persisted adapter intent. It stores the
desired values in the state store, reapplies them on connect by default, and
handles drift with a configurable policy.

```python
from unified_trading_execution.binance import MarginMode, PositionMode

await engine.set_leverage(
    btc_usdm,
    10,
    on_drift="halt",
    auto_apply_on_connect=True,
)
await engine.set_margin_mode(btc_usdm, MarginMode.ISOLATED)
await engine.set_position_mode(PositionMode.HEDGE)

current_leverage = await engine.get_leverage(btc_usdm)
current_margin_mode = await engine.get_margin_mode(btc_usdm)
current_position_mode = await engine.get_position_mode()

await engine.remove_leverage(btc_usdm)
await engine.remove_margin_mode(btc_usdm)
await engine.remove_position_mode()
```

| Setting | Scope | Binance values |
|---|---|---|
| Leverage | One product symbol | Integer multiplier |
| Margin mode | One product symbol | `CROSS` (`cross`), `ISOLATED` (`isolated`) |
| Position mode | Whole account | `ONE_WAY` (`one_way`), `HEDGE` (`hedge`) |

Stored intent uses flat key value rows in the state store's `adapter_config`
table, for example:

```
leverage.usd_m.BTCUSDT                    = "10"
leverage.policy.on_drift.usd_m.BTCUSDT    = "halt"
leverage.policy.auto_apply.usd_m.BTCUSDT  = "1"
margin_mode.coin_m.BTCUSD_PERP            = "isolated"
position_mode                             = "hedge"
position_mode.policy.on_drift             = "halt"
```

On a cold connect the adapter reads those keys, loads exchange metadata for the
USDⓈ-M and COIN-M products it finds there, and only then resolves the stored
intent. A metadata load failure fails the connect rather than silently
skipping the stored settings.

### Change guards

A live change is refused while the affected scope has open orders, open algo
orders, or a position that is not flat. The adapter does not cancel orders or
close positions for you. Position mode applies to every symbol, so a position
mode change is refused while either Futures product has open orders, algo
orders, or an open position. The adapter serializes its own checks with its
order operations, but external activity can still race the Binance request.

Removing a setting deletes local intent only. It does not change the venue
setting.

### Drift policy

`on_drift` accepts:

| Value | Effect |
|---|---|
| `"halt"` | Publishes a drift event, enters a halt for the affected scope, and refuses exposure increasing orders there. This is the default |
| `"notify"` | Publishes a drift event and leaves the venue unchanged |
| `"reapply"` | Restores the stored value on the venue and publishes a drift event |

Drift is checked by `reconcile_user_intent()`, which the engine runs during
reconciliation. When the venue returns to the stored value, an active halt
clears.

## Market data

```python
from unified_trading_execution.trailing import CandleTimeframe

ticker = await engine.fetch_ticker(btc_usdm)
candles = await engine.fetch_candles(btc_usdm, CandleTimeframe.H1, limit=200)
```

- `fetch_ticker` fills `last`, `bid`, and `ask` for every product, plus `mark`
  for Futures. Spot has no mark price.
- The minimum interval between ticker reads is 2 seconds. Live ticker streaming
  is not offered; `streaming_ticker` is `False`.
- `fetch_candles` supports every core timeframe: `M1`, `M5`, `M15`, `M30`,
  `H1`, `H4`, `H8`, `H12`, and `D1`. It returns closed candles oldest first and
  drops the still forming bar.

## Account streams and reconciliation

`connect()` starts private streams for each product. The adapter translates
Spot execution and balance updates, USDⓈ-M and COIN-M order and position
updates, and algo order updates into core events. REST snapshots fill the same
shapes:

```python
positions = await engine.fetch_positions()
balances = await engine.fetch_balances()
orders = await engine.fetch_open_orders()
fills = await engine.fetch_fills()
```

- **Balances** are keyed by product and currency, for example `SPOT:USDT` and
  `USD_M:USDT`, because Binance keeps separate wallets per product.
- **Open orders** include USDⓈ-M and COIN-M algo orders. Adapter owned
  protection and trailing orders are excluded from the ordinary order mirror.
  A foreign `TRAILING_STOP_MARKET` algo order is represented as a core `STOP`
  order, because the portable order model has no trailing type.
- **Fills** are limited to symbols the adapter knows from stored orders,
  positions, open orders, or stream activity. Fills on unrelated external
  symbols cannot be discovered automatically.
- **Positions** carry the leg ID in `position_id`, using the
  `{product}:{symbol}:{LONG|SHORT|BOTH}` form.

## Error handling

Every Binance specific error is translated into the core exception hierarchy
before it crosses the adapter boundary. The engine never receives a raw Binance
error code.

### Mapped error groups

| Core error | Typical Binance codes |
|---|---|
| `RateLimitError` | `-1003`, `-1015`, `-1034`, HTTP 418 and 429 |
| `PlatformConnectionError` | `-1000`, `-1001`, `-1006`, `-1007`, `-1016`, HTTP 5xx |
| `InvalidSymbolError` | `-1121`, `-1122`, `-4144` |
| `InvalidOrderError` | `-1013`, `-1014`, `-1102`, `-1106`, `-2010`, `-2020`, the -4000 series, and many others |
| `InsufficientBalanceError` | `-2010`, `-2018`, `-2019`, `-2028`, `-4050`, `-4051` |
| `OrderNotFoundError` | `-2013` |
| `DuplicateOrderIdError` | `-4116` |
| `MarketClosedError` | `-4140`, `-4141` |
| `PlatformError` | Remaining mapped codes, HTTP 401 and 403, and unknown codes |

An order rejection carrying an insufficient balance, closed market, unknown
order, or duplicate order message is reclassified into the matching error type
even when the code alone would not say so.

Any code not in the table becomes `PlatformError` with the code, HTTP status,
message, and SDK exception type attached in `platform_error`. Request URLs and
response objects are excluded, so signed data is never retained.

Transport failures become `PlatformConnectionError`. That includes aiohttp
`ClientError`, `OSError`, and the adapter's own read timeouts.

### Read timeouts and order timeouts

Read paths map `TimeoutError` to `PlatformConnectionError("Binance request
timed out")`. This covers positions, balances, open orders, fills, metadata,
market data, protection reads, position risk, position mode, configuration
guards, and COIN-M algo reads.

Order mutations keep the raw `TimeoutError`. The engine catches it and checks
whether the order already exists before retrying, which keeps a timed out
placement from becoming a duplicate order. Emitting a connection error there
would hide the ambiguity from that check.

### Position side rejections

Codes -4061 and -1102 map to `InvalidOrderError`. When the rejected order had no
`position_id`, the adapter replaces Binance's message with one that names the
leg you need to set, for example:

```
Binance requires a hedge position side for this order; set position_id to
'usd_m:BTCUSDT:LONG' or 'usd_m:BTCUSDT:SHORT'
```

The original `BinanceAPIException` is kept as `__cause__` for debugging.

## Rate limits

`get_rate_limits()` returns a snapshot of the tightest observed REST budget.
The tracker reads Binance's rate limit headers and response payload counters
from adapter requests.

Binance applies several independent limits and weights requests per endpoint,
while the core exposes one shared budget. The snapshot is therefore
approximate, not complete request throttling, and it only observes requests
that pass through the adapter. Buckets with no observed counter are omitted
rather than guessed.

## Events

The adapter publishes the core events for connections, orders, fills,
positions, and balances. It also publishes these Futures configuration events:

| Event | When |
|---|---|
| `FuturesSettingAppliedEvent` | A leverage, margin mode, or position mode change was accepted and persisted |
| `FuturesSettingApplyFailedEvent` | Stored intent could not be applied on connect, or a drift reapply failed, and carries the reason |
| `FuturesSettingDriftEvent` | The venue value differs from stored intent and carries both values and the action taken |
| `FuturesMarginModeChangedEvent` | A symbol's margin mode changed on the venue |
| `FuturesPositionModeChangedEvent` | The account position mode changed on the venue |

```python
from unified_trading_execution.binance.events import FuturesSettingDriftEvent

def on_drift(event: FuturesSettingDriftEvent) -> None:
    print(
        f"{event.setting} drift: stored={event.stored_value}, "
        f"platform={event.platform_value}, action={event.action_taken}"
    )

engine.event_bus.subscribe(FuturesSettingDriftEvent, on_drift)
```

## Platform specific limitations

- **No Spot order modification.** Spot orders cannot be repriced or resized.
  Cancel and replace instead.
- **No conditional order modification.** `STOP` and `STOP_LIMIT` orders on any
  product cannot be modified. Position TP/SL is replaced by cancel and place.
- **Order level TP/SL is Futures MARKET only.** Spot, resting orders, and
  `reduce_only` orders reject attachments.
- **Reduce only does not exist on Spot.**
- **Hedge Mode requires `position_id`.** Futures orders without it are rejected
  by the venue, and the adapter explains how to set it.
- **Leverage and margin mode are per product symbol.** They cannot be set at
  the account level through this adapter.
- **Native trailing is percent only.** Price and ATR offsets, steps, initial
  stops, and take profits route to synthetic protection. Spot trailing is
  synthetic.
- **Ticker streaming is not offered.** Poll `fetch_ticker` no faster than once
  every 2 seconds.
- **Fill discovery needs known symbols.** Fills on symbols the adapter has
  never seen cannot be fetched automatically.
- **Rate limits are an approximate snapshot.** One shared budget cannot model
  every Binance endpoint weight.

## Testing

Unit tests cover product resolution, symbol conversion, metadata parsing, error
and order translation, account streams, reconciliation snapshots, order
lookup, market data, trailing stops, position protection, and Futures
configuration behavior. They mock SDK client and socket construction and never
reach the network:

```bash
pytest packages/adapter-binance/tests/unit/
```

Integration tests are opt in and read the public Demo catalogs with no
credentials:

```bash
BINANCE_DEMO=true pytest packages/adapter-binance/tests/binance_integration/
```

The REST URL smoke test sends read only `ping` requests to production, Testnet,
and Demo Trading endpoints. It needs no credentials and requires
`BINANCE_REST_URL_SMOKE=true`:

```bash
BINANCE_REST_URL_SMOKE=true pytest packages/adapter-binance/tests/binance_integration/test_rest_urls.py
```

Account stream, order, position protection, and Futures configuration tests
need dedicated sandbox credentials and their own opt in flags. They create and
cancel passive sandbox orders, so use accounts that nothing else is trading on:

| Suite | Opt in |
|---|---|
| Account streams | `BINANCE_ACCOUNT_STREAM_ORDER_INTEGRATION=true` |
| Futures configuration | `BINANCE_FUTURES_CONFIG_INTEGRATION=true` |
| Order lifecycle | `BINANCE_DEMO_ORDER_INTEGRATION=true` (or Testnet equivalent) |

Set `BINANCE_TESTNET=true` for Testnet or `BINANCE_DEMO=true` for Demo Trading.
Testnet order tests use per product keys: `BINANCE_SPOT_TESTNET_API_KEY`,
`BINANCE_USDM_TESTNET_API_KEY`, and `BINANCE_COINM_TESTNET_API_KEY` with their
matching secrets. Demo order tests use `BINANCE_DEMO_API_KEY` and
`BINANCE_DEMO_API_SECRET`.

The position protection lifecycle test opens a small position on USDⓈ-M
`BTCUSDT` and COIN-M `BTCUSD_PERP`, attaches and reads back TP/SL, reprices and
clears each side, checks open order reconciliation, and cleans up. It needs a
clean symbol and one way position mode.

Never commit API credentials.

## Working with multiple adapters

One engine instance manages exactly one platform. Create separate engine
instances to trade on Binance and another venue at the same time:

```python
from unified_trading_execution.binance import BinanceEngine, BinanceConfig

binance = BinanceEngine(BinanceConfig(
    api_key="...", api_secret="...", testnet=True,
))
await binance.connect()

# bybit = BybitEngine(BybitConfig(...))
# await bybit.connect()
```

Each state store is bound to one platform and one account when its engine
connects. Reusing a store for a different platform or account raises
`StateStoreOwnershipError`, so give each engine its own store.

## Advanced usage

`BinanceEngine` and `SyncBinanceEngine` are the recommended path. For direct
adapter control, a shared event bus, or a custom state store, use the two
object pattern:

```python
from unified_trading_execution import Engine
from unified_trading_execution.binance import BinanceAdapter, BinanceConfig
from unified_trading_execution.events import EventBus
from unified_trading_execution.state.store import SQLiteStateStore

bus = EventBus()
store = SQLiteStateStore("my_data.db")
adapter = BinanceAdapter(BinanceConfig(api_key="...", api_secret="...", testnet=True))

engine = Engine(adapter, state_store=store, event_bus=bus)
await engine.connect()
await engine.ashutdown()
```

```python
from unified_trading_execution.binance import BinanceAdapter, BinanceConfig
from unified_trading_execution.sync import SyncEngine

engine = SyncEngine(BinanceAdapter(BinanceConfig(
    api_key="...", api_secret="...", testnet=True,
)))
engine.connect()
engine.shutdown()
```

Use the two object path when you need to share one `EventBus` across engines,
pass a custom `StateStore`, call raw adapter methods that bypass the engine's
risk pipeline, or test with a `MockAdapter` instead of a live venue.
