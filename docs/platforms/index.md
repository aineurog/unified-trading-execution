# Platform guides

Each guide covers credentials, the testnet and live switch, the adapter's
configuration, and the venue specific behaviour you need to know. All adapters
speak the same canonical types, so moving between them changes construction and
the occasional platform quirk, not your trading logic.

| Platform | Products | Status | Install extra | Guide |
| --- | --- | --- | --- | --- |
| Binance | Spot, USDⓈ-M Futures, COIN-M Futures | Supported | `binance` | [Binance](binance.md) |
| Bybit | Spot, linear and inverse perpetuals | Supported | `bybit` | [Bybit](bybit.md) |
| Hyperliquid | Perpetuals | Supported | `hyperliquid` | [Hyperliquid](hyperliquid.md) |
| Interactive Brokers | Stocks, options, futures | Supported | `ibkr` | [Interactive Brokers](ibkr.md) |
| MetaTrader 5 | Forex, CFDs | Supported (Windows) | `metatrader` | [MetaTrader 5](mt5.md) |
| cTrader | Forex, CFDs | In development | `ctrader` | [cTrader](ctrader.md) |
| CCXT (breadth tier) | Crypto spot and derivatives across CCXT exchanges | Experimental (Kraken spot candidate, OKX linear swap demo mock tested) | `ccxt` | [CCXT](ccxt.md) |

## Two ways to start an adapter

Every supported platform exports three things from its subpackage: the
`Adapter`, its `Config`, and a convenience engine that wires the two together.

**Convenience engine.** One object, no manual wiring:

```python
from unified_trading_execution.binance import BinanceConfig, BinanceEngine

engine = BinanceEngine(BinanceConfig(api_key="...", api_secret="...", testnet=True))
engine.connect()
```

Each platform also provides a blocking `SyncXEngine`, for example
`SyncBinanceEngine` and `SyncBybitEngine`.

**Raw adapter with the core `Engine`.** Use this when you want to supply your own
event bus, state store, reference price callback, or configuration overrides:

```python
from unified_trading_execution.binance import BinanceAdapter, BinanceConfig

engine = ute.Engine(adapter=BinanceAdapter(BinanceConfig(api_key="...", api_secret="...")))
```

Both forms share the same engine behaviour: risk checks, reconciliation, halts,
events, trailing, and history.

## Credentials and environments

Credentials are passed through each adapter's config dataclass, never as loose
arguments. Every config carries a testnet or demo switch. Use testnet
credentials first and confirm order and position behaviour before trading live
funds. The individual guides list the exact fields and defaults.
