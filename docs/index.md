# Unified Trading Execution

A modular, plug and play order execution library for Python. One consistent API
for placing, modifying, and tracking orders across crypto exchanges and
traditional brokers, with no rewrite when you add a venue.

```bash
pip install "unified-trading-execution[bybit]"
```

```python
from decimal import Decimal

import unified_trading_execution as ute
from unified_trading_execution.bybit import BybitAdapter, BybitConfig

engine = ute.Engine(
    adapter=BybitAdapter(BybitConfig(api_key="...", api_secret="...", testnet=True)),
)
engine.connect()

btc = ute.Instrument(symbol="BTC", quote_currency="USDT", asset_class=ute.AssetClass.SPOT)
result = engine.place_order(
    ute.UnifiedOrder(
        instrument=btc,
        order_type=ute.OrderType.MARKET,
        side=ute.OrderSide.BUY,
        quantity=Decimal("0.001"),
        time_in_force=ute.TimeInForce.IOC,
    )
)
print(result.client_order_id, result.status)
```

## Why use it

- **One interface, many venues.** An `Adapter` translates each platform's
  native API into a small set of canonical types. Your trading code targets the
  types, not the venue.
- **State you can trust.** The engine keeps a local mirror of orders, positions,
  and balances, then reconciles it against the venue so drift is detected and
  corrected.
- **Safety before dispatch.** Every order passes an ordered risk chain, and a
  halt state machine blocks new exposure when reconciliation finds a mismatch.
- **Observability built in.** A typed event bus, an audit trail, and history
  accessors make it possible to observe and reconstruct what happened.
- **Native or synthetic trailing stops.** Trailing either uses the venue's own
  stop order or is managed by the engine, with one API for both.
- **Async and sync.** `Engine` is fully asynchronous. `SyncEngine` is a
  blocking facade over the same code for scripts and notebooks.

## Supported platforms

| Platform | Products | Install extra |
| --- | --- | --- |
| Binance | Spot, USDⓈ-M Futures, COIN-M Futures | `binance` |
| Bybit | Spot, linear and inverse perpetuals | `bybit` |
| Hyperliquid | Perpetuals | `hyperliquid` |
| Interactive Brokers | Stocks, options, futures | `ibkr` |
| MetaTrader 5 | Forex, CFDs (Windows only) | `metatrader` |
| cTrader | In development | `ctrader` |

## Where to go next

- [Installation](installation.md) — install the core package and one adapter.
- [Quickstart](quickstart.md) — place your first order on a testnet, async and
  sync.
- [Core concepts](concepts/index.md) — understand the types, state model, risk
  chain, halts, events, trailing, and history.
- [Platform guides](platforms/index.md) — credentials, testnet versus live, and
  venue specifics.
- [API reference](api/index.md) — generated from source docstrings.

The library requires Python 3.11 or newer.
