# Quickstart

This walkthrough places a market order on the Bybit testnet. It shows the async
`Engine` and the blocking `SyncEngine`, which wrap the same logic. Both examples
construct a `BybitConfig` first; credentials come from the venue and the
testnet switch lives in the config.

!!! warning "Use testnet credentials first"
    The examples set `testnet=True`. Confirm the order and position behaviour you
    expect on a testnet or demo account before pointing at live funds.

## Async

```python
import asyncio
from decimal import Decimal

import unified_trading_execution as ute
from unified_trading_execution.bybit import BybitAdapter, BybitConfig


async def main() -> None:
    engine = ute.Engine(
        adapter=BybitAdapter(
            BybitConfig(api_key="...", api_secret="...", testnet=True)
        ),
        state_store=ute.SQLiteStateStore("./ute_data/bybit_testnet.db"),
    )
    await engine.connect()

    btc = ute.Instrument(
        symbol="BTC",
        quote_currency="USDT",
        asset_class=ute.AssetClass.SPOT,
    )
    spec = await engine.fetch_instrument_spec(btc)
    print(f"tick={spec.tick_size} min_qty={spec.min_qty}")

    result = await engine.place_order(
        ute.UnifiedOrder(
            instrument=btc,
            order_type=ute.OrderType.MARKET,
            side=ute.OrderSide.BUY,
            quantity=Decimal("0.001"),
            time_in_force=ute.TimeInForce.IOC,
        )
    )
    print(f"{result.client_order_id}: {result.status}")

    await engine.ashutdown()


asyncio.run(main())
```

## Sync

```python
from decimal import Decimal

import unified_trading_execution as ute
from unified_trading_execution.bybit import BybitAdapter, BybitConfig

engine = ute.SyncEngine(
    adapter=BybitAdapter(
        BybitConfig(api_key="...", api_secret="...", testnet=True)
    ),
    state_store=ute.SQLiteStateStore("./ute_data/bybit_testnet.db"),
)
engine.connect()

btc = ute.Instrument(
    symbol="BTC",
    quote_currency="USDT",
    asset_class=ute.AssetClass.SPOT,
)
spec = engine.fetch_instrument_spec(btc)
print(f"tick={spec.tick_size} min_qty={spec.min_qty}")

result = engine.place_order(
    ute.UnifiedOrder(
        instrument=btc,
        order_type=ute.OrderType.MARKET,
        side=ute.OrderSide.BUY,
        quantity=Decimal("0.001"),
        time_in_force=ute.TimeInForce.IOC,
    )
)
print(f"{result.client_order_id}: {result.status}")

engine.shutdown()
```

## What the steps do

1. **Build the adapter.** Each adapter takes an immutable config dataclass, not
   loose strings. `testnet=True` selects Bybit's testnet.
2. **Construct the engine.** Pass the adapter and, optionally, a state store.
   The store is where the local mirror lives. Pass your own to control the path;
   see [State mirror and reconciliation](concepts/state-and-reconciliation.md).
3. **Connect.** `connect()` starts the account stream, binds the state store to
   the resolved account, runs an initial reconciliation, and restores any
   persisted halt and trailing state.
4. **Describe the instrument.** `Instrument` is a structured object, not a
   string. Spot pairs need `symbol`, `quote_currency`, and `asset_class`. Futures
   and options need a `multiplier`; see
   [Instruments and orders](concepts/instruments-and-orders.md).
5. **Place the order.** `UnifiedOrder` is venue agnostic. The engine runs the
   risk chain, dispatches to the adapter, records the result in the mirror, and
   emits events.
6. **Shut down cleanly.** `ashutdown()` (async) or `shutdown()` (sync) stops the
   background workers, then disconnects the adapter.

## Next steps

- [Core concepts](concepts/index.md) explains what each component does and why.
- [Event bus](concepts/event-bus.md) shows how to react to fills and status
  changes.
- [Platform guides](platforms/index.md) cover credentials and venue specifics.
- [Examples](examples.md) has complete, runnable programs.
