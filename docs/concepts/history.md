# History and audit

The state store keeps a durable record of everything that happened. The engine
exposes read accessors for it, separate from the live mirror. History survives
restarts and is the source of truth for reconstructing past activity.

## Accessors

All history accessors are asynchronous and filter by an optional time window.
Pass datetimes with a time zone; `None` means the open end of the range.

| Method | Returns |
| --- | --- |
| `get_order_history(instrument=None, start=None, end=None)` | `OrderRecord` list. Every order lifecycle snapshot. |
| `get_fill_history(instrument=None, position_id=None, start=None, end=None)` | `FillRecord` list. |
| `get_balance_history(currency=None, start=None, end=None)` | `Balance` list over time. |
| `get_reconciliation_events(start=None, end=None)` | `ReconciliationEvent` list. Each pass, its mismatches, and duration. |
| `get_halt_events(start=None, end=None)` | `HaltEvent` list. Every halt entry and clear, with reason and who cleared it. |
| `get_audit_events(start=None, end=None)` | `AuditEvent` list. Order placed, modified, and cancelled records. |

```python
from datetime import UTC, datetime, timedelta

from decimal import Decimal

since = datetime.now(tz=UTC) - timedelta(days=1)

orders = await engine.get_order_history(start=since)
fills = await engine.get_fill_history(instrument=btc, start=since)
halts = await engine.get_halt_events(start=since)

filled = sum(fill.fill_quantity for fill in fills)
print(f"{len(orders)} orders, {filled} BTC filled, {len(halts)} halt events")
```

## What is recorded

- **Orders.** Current snapshots plus an append-only lifecycle record of every
  state transition, so a terminal order is never lost even after it leaves the
  open set.
- **Fills.** One record per fill, keyed by the venue execution id
  (`platform_fill_id`). A trade reported under different client ids by the
  stream and REST paths is still one fill.
- **Balances.** Balance snapshots over time.
- **Reconciliation.** Every pass with its mismatches and duration.
- **Halts.** Every entry and clear, with the cause and whether a human cleared
  it.
- **Audit.** Order placed, modified, and cancelled events with structured
  payloads.

## History versus analytics

History is raw. The library records facts; it does not compute profit and loss,
win rate, drawdown curves, or other analytics. That separation keeps the core
small and lets your own reporting layer run against plain, inspectable data.

## Direct store access

The accessors cover the common queries. The underlying `StateStore` on
`engine.state_store` exposes the same data with more filters, such as
`query_orders`, `query_fills`, `query_positions`, `query_balances`,
`query_open_orders`, `query_reconciliation_events`, `query_halt_events`, and
`query_audit_events`. Because the default backend is SQLite, you can also open
the database file directly with any SQLite tool for inspection or backup; see
[State mirror and reconciliation](state-and-reconciliation.md).
