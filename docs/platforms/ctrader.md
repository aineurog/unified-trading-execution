# cTrader

!!! note "Status: in development"
    The cTrader adapter is not ready for use. This page describes the intended
    scope and what exists today. Do not point it at a live account.

## What exists today

The `ctrader` extra installs without a vendor SDK dependency, and the package
exposes `unified_trading_execution.ctrader.CTraderAdapter`. The class implements
the adapter interface shape but every operation raises `NotImplementedError`.
It is a placeholder that marks the intended API surface, not a working adapter.

```python
from unified_trading_execution.ctrader import CTraderAdapter

adapter = CTraderAdapter(
    client_id="...",
    client_secret="...",
    access_token="...",
    testnet=True,
)
# await adapter.connect() raises NotImplementedError
```

## Intended scope

When complete, the adapter will target cTrader forex and CFD accounts. It will
translate the canonical types to the cTrader Open API, with credentials supplied
as a config object matching the other adapters, a testnet switch, and the same
engine behaviour: risk checks, reconciliation, halts, events, trailing, and
history.

## What to use instead

For forex and CFDs today, use the [MetaTrader 5 adapter](mt5.md) on Windows.
For crypto, use [Binance](binance.md), [Bybit](bybit.md), or
[Hyperliquid](hyperliquid.md).

If you want to build the cTrader adapter, the
[adapter interface](../concepts/adapter-interface.md) and the
[contributing guide](../contributing.md) describe the contract to implement.
