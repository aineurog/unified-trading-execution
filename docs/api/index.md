# API reference

These pages are generated directly from the source docstrings with
`mkdocstrings`, so they always match the code. Use them for exact signatures,
field definitions, and exception hierarchies.

- [Engine](engine.md) — `Engine` and `SyncEngine`.
- [Types](types.md) — `Instrument`, `InstrumentSpec`, orders, fills,
  positions, balances, and the shared enums.
- [Adapter interface](adapter.md) — the `Adapter` contract and capability
  objects.
- [State store](state.md) — `StateStore`, `SQLiteStateStore`, the halt state
  machine, and reconciliation.
- [Risk](risk.md) — `RiskConfig` and the validator chain.
- [Events](events.md) — event and audit types, and the `EventBus`.
- [Trailing](trailing.md) — trailing types and the `TrailingManager`.
- [Errors](errors.md) — the exception hierarchy.

## Adapters

Each platform adapter, its config dataclass, and its convenience engine are
documented in the [platform guides](../platforms/index.md). Adapter modules
import a vendor SDK, so they are described there rather than generated here.

## Core objects at a glance

| Name | Import |
| --- | --- |
| `Engine`, `SyncEngine` | `unified_trading_execution` |
| `Instrument`, `UnifiedOrder`, `OrderResult`, `OrderRecord`, `FillRecord`, `Position`, `Balance` | `unified_trading_execution` |
| `AssetClass`, `OrderType`, `OrderSide`, `TimeInForce`, `OrderStatus` | `unified_trading_execution` |
| `SQLiteStateStore`, `StateStore`, `RateLimits` | `unified_trading_execution` |
| `EventBus` and event types | `unified_trading_execution` |
| `RiskConfig` | `unified_trading_execution.risk` |
| Trailing types | `unified_trading_execution.trailing` |
