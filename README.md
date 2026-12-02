<h1 align="center">Unified Trading Execution</h1>

<p align="center">
  <strong>One interface for placing, modifying, and tracking orders across crypto exchanges and traditional brokers.</strong>
</p>

<p align="center">
  <a href="https://pypi.org/project/unified-trading-execution/"><img alt="PyPI version" src="https://img.shields.io/pypi/v/unified-trading-execution.svg"></a>
  <a href="https://pypi.org/project/unified-trading-execution/"><img alt="Python versions" src="https://img.shields.io/pypi/pyversions/unified-trading-execution.svg"></a>
  <a href="LICENSE"><img alt="License: Apache 2.0" src="https://img.shields.io/badge/License-Apache_2.0-blue.svg"></a>
  <a href="https://github.com/aineurog/unified-trading-execution/actions/workflows/ci.yml"><img alt="CI status" src="https://github.com/aineurog/unified-trading-execution/actions/workflows/ci.yml/badge.svg?branch=main"></a>
  <a href="https://unified-trading-execution.readthedocs.io/"><img alt="Documentation" src="https://readthedocs.org/projects/unified-trading-execution/badge/?version=latest"></a>
</p>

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
| CCXT (breadth tier) | Crypto spot and derivatives across CCXT exchanges; Kraken spot is a candidate, OKX linear swaps are mock tested in demo | `ccxt` |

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
pip install "unified-trading-execution[ccxt]"

# Every adapter
pip install "unified-trading-execution[all]"
```

Each adapter extra installs the vendor SDK that adapter needs. Importing an
adapter whose SDK is missing raises the vendor's `ImportError`.

## Quickstart (async)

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

## Quickstart (sync)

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

Use testnet credentials first and confirm order and position behaviour before
pointing at live funds.

## Documentation

Full documentation is hosted at
**[unified-trading-execution.readthedocs.io](https://unified-trading-execution.readthedocs.io/)**.
It covers:

- Installation and the unified import namespace.
- A quickstart for the async and sync APIs.
- Core concepts: instruments and orders, the adapter interface, the state mirror
  and reconciliation, risk checks and halts, the event bus, trailing stops, and
  history.
- One guide per platform.
- Worked examples.
- An API reference generated from source docstrings.
- A FAQ and a contribution guide.

## Development

The repository is a uv workspace. Install every package and the development
tools with:

```bash
uv sync
```

Run the checks with `uv run pytest`, `uv run ruff check`, `uv run mypy`, and
`uv run lint-imports`. See `CONTRIBUTING.md` for details.

## License

Apache License 2.0. See [LICENSE](LICENSE).
