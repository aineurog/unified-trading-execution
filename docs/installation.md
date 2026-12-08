# Installation

The library is published on PyPI as a single distribution,
`unified-trading-execution`. The base install contains the core engine, types,
risk checks, state mirror, event bus, and trailing subsystem. Platform adapters
are installed as extras.

## Requirements

- Python 3.11 or newer.
- MetaTrader 5 support requires Windows; its `MetaTrader5` dependency is only
  installed on Windows and the extra has no effect elsewhere.

## Core only

```bash
pip install unified-trading-execution
```

This gives you the canonical types, `Engine`, `SyncEngine`, the SQLite state
store, the risk chain, the halt state machine, the event bus, and the trailing
manager. You can write against these without installing any venue.

## Core plus one adapter

Each extra pulls in the core package and the vendor SDK that adapter needs.

```bash
pip install "unified-trading-execution[binance]"
pip install "unified-trading-execution[bybit]"
pip install "unified-trading-execution[hyperliquid]"
pip install "unified-trading-execution[ibkr]"
pip install "unified-trading-execution[metatrader]"   # Windows only
pip install "unified-trading-execution[ccxt]"
```

The `ccxt` extra installs a pinned CCXT release. The adapter ships inside the
core distribution and imports without CCXT until you connect; see the
[CCXT guide](platforms/ccxt.md) for the current pin and the profile model.

## Every adapter

```bash
pip install "unified-trading-execution[all]"
```

`all` installs every adapter SDK that has one, including CCXT. cTrader currently
has no vendor SDK dependency and is included in the core distribution; see its
[platform guide](platforms/ctrader.md) for status. The CCXT adapter is a
breadth tier path: no profile in the shipped allowlist is enabled for general
use yet.

## Import namespace

All public names live under the `unified_trading_execution` package. Core types
and the engine are available from the top level. Each adapter exposes its
adapter, configuration, and convenience engine from its own subpackage.

```python
import unified_trading_execution as ute

from unified_trading_execution.bybit import BybitAdapter, BybitConfig, BybitEngine
from unified_trading_execution.binance import BinanceAdapter, BinanceConfig, BinanceEngine
from unified_trading_execution.hyperliquid import HyperliquidAdapter, HyperliquidConfig
from unified_trading_execution.ibkr import IBKRAdapter, IBKRConfig
from unified_trading_execution.mt5 import MT5Adapter, MT5Config
from unified_trading_execution.ccxt import CcxtAdapter, CcxtConfig
```

Adapter subpackages import their vendor SDK when the module loads. Install the
matching extra, or the vendor package yourself, before importing the adapter.
Importing an adapter whose SDK is missing raises the vendor's `ImportError`.

## Development install

The repository is a uv workspace. Install all workspace packages and the
development tools in one step:

```bash
uv sync
```

Then run the checks described in the [contributing guide](contributing.md).
