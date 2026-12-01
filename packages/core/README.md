# Unified Trading Execution

A modular, plug and play order execution library for Python. It provides one
consistent interface for placing, modifying, and tracking orders across crypto
exchanges and traditional brokers, so your trading code targets canonical types
instead of a specific venue.

- **One interface, many venues.** An adapter translates each platform into a
  small set of canonical types.
- **State you can trust.** A local mirror of orders, positions, and balances is
  reconciled against the venue, and drift is corrected.
- **Safety before dispatch.** Every order passes an ordered risk chain, and a
  halt state machine blocks new exposure when reconciliation finds a mismatch.
- **Observability built in.** A typed event bus, an audit trail, and history
  accessors let you observe and reconstruct what happened.
- **Trailing stops.** Native venue trailing or engine managed synthetic
  trailing, behind one API.
- **Async and sync.** `Engine` is asynchronous. `SyncEngine` is a blocking
  facade over the same code.

## Supported platforms

| Platform | Products | Install extra |
| --- | --- | --- |
| Binance | Spot, USDⓈ-M Futures, COIN-M Futures | `binance` |
| Bybit | Spot, linear and inverse perpetuals | `bybit` |
| Hyperliquid | Perpetuals | `hyperliquid` |
| Interactive Brokers | Stocks, options, futures | `ibkr` |
| MetaTrader 5 | Forex, CFDs (Windows only) | `metatrader` |
| cTrader | In development | `ctrader` |

## Installation

Python 3.11 or newer is required.

```bash
# Core only: types, engine, risk checks, state mirror
pip install unified-trading-execution

# Core plus one adapter
pip install "unified-trading-execution[binance]"
pip install "unified-trading-execution[bybit]"
pip install "unified-trading-execution[hyperliquid]"
pip install "unified-trading-execution[ibkr]"
pip install "unified-trading-execution[metatrader]"   # Windows only

# Every adapter
pip install "unified-trading-execution[all]"
```

## Quickstart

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

Use testnet credentials first and confirm order and position behaviour before
pointing at live funds.

## Documentation

Full documentation, core concepts, platform guides, examples, and an API
reference are at
**https://unified-trading-execution.readthedocs.io/**.

Source and issues: **https://github.com/aineurog/unified-trading-execution**.

## License

Apache License 2.0. See the
[LICENSE](https://github.com/aineurog/unified-trading-execution/blob/main/LICENSE).
