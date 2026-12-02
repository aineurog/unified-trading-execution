# Risk checks and halts

Two safety mechanisms run before an order reaches a venue: an ordered risk chain
that validates every request, and a halt state machine that blocks new exposure
when reconciliation finds account drift.

## The risk chain

Every order passes five validators in order. The first failure rejects the
order immediately; later validators do not run. The validators are pure: they
take data the engine already fetched and either pass or raise. None performs
I/O.

| Step | Validator | What it checks | Raises |
| --- | --- | --- | --- |
| 1 | Symbol validity | The instrument is known and an `InstrumentSpec` is cached. | `InvalidSymbolError` |
| 2 | Order size | Quantity against `min_qty`, `max_qty`, `qty_precision`, configured size caps, and notional caps. | `InvalidSymbolError` |
| 3 | Price sanity | Any order price and any TP/SL trigger price against an injected reference price, within `max_price_deviation_pct`. Skips with a warning when no reference price is available. | `InvalidSymbolError` |
| 4 | Duplicate submission | The `client_order_id` is not already submitted or in flight. | `DuplicateOrderIdError` |
| 5 | Rate limit | The engine's tracked call budget for this platform and account is not exhausted. | `RateLimitError` |

Thresholds are configurable; individual validators cannot be disabled.

```python
from decimal import Decimal

from unified_trading_execution.risk import RiskConfig

engine = ute.Engine(
    adapter=adapter,
    risk_config=RiskConfig(
        max_order_size=Decimal("10"),
        max_order_notional=Decimal("100000"),
        max_price_deviation_pct=Decimal("2.0"),
    ),
    get_reference_price=lambda instrument: Decimal("50000"),  # synchronous, no I/O
)
```

The price check needs a reference price. The engine does not own a market data
pipeline; you inject one with `get_reference_price`, a synchronous callback that
returns a `Decimal` or `None`. If it returns `None`, the check is skipped with a
logged warning rather than blocking the order.

TP/SL attachments are not special cased. When placed or modified with an order,
their trigger prices pass the same price sanity check.

## The halt state machine

Halting is an explicit state machine, not a passive wait. A halt moves
`ACTIVE → HALTED → ACTIVE` (cleared).

### When it engages

Two kinds of evidence trigger a halt:

- A reconciliation **position quantity mismatch** halts the affected instrument.
- A reconciliation **balance mismatch** halts the account wide.
- An **unresolved order submission** halts the affected instrument. This happens
  when an order request fails ambiguously, typically a timeout, and the
  recovery lookup can neither find the order nor certify that the venue never
  received it. Retrying blindly could double the position, so the order is
  treated as possibly live.

Orphan orders and partial fill discrepancies are corrected without halting,
because they are order level artefacts, not evidence that account state drifted.

### Unresolved submissions

Every order request persists a durable submission intent with its generated
client order ID before the adapter is called. When the outcome is unknown, the
engine asks the adapter to resolve the intent, on the spot and again after a
restart or on every reconciliation pass:

- **Found** — the order landed. The engine persists the order and returns it.
- **Authoritatively absent** — the venue confirms it never received the order.
  No halt is entered and the original timeout propagates, so a retry is safe.
- **Indeterminate** — the evidence is incomplete. The instrument is halted with
  reason `unresolved_order_submission` and the call raises
  `OrderSubmissionUnresolvedError`.

An intent that was persisted but never dispatched (a crash before the adapter
call) is resolved without a halt, because no request could have left.

Reduce only and closing orders remain allowed during this halt, so it can never
trap you in a position. A clean reconciliation does not clear it: only evidence
that the submission itself resolved does. In `AUTOMATIC` mode that resolution
clears the halt; in `MANUAL` mode clear it with `engine.clear_halt`.

### What a halt blocks

While halted, only orders that would open or increase exposure on the affected
instrument or account are rejected, immediately and with a typed error:

- `InstrumentHaltedError` for an instrument halt.
- `AccountHaltedError` for an account halt.

Everything else keeps working:

- Reduce only and closing orders.
- Order cancellation.
- All reads: positions, balances, order status, and history.

A mismatch must never trap you in a position you cannot exit.

### How it clears

`HaltConfig` controls the behaviour, with safe defaults:

| Option | Default | Meaning |
| --- | --- | --- |
| `auto_halt_enabled` | `True` | Whether reconciliation may enter a halt at all. |
| `closing_orders_permitted` | `True` | Whether reduce only orders remain allowed during a halt. |
| `clear_mode` | `AUTOMATIC` | Whether a clean reconciliation clears the halt, or an explicit call is required. |

In `AUTOMATIC` mode, the next reconciliation that confirms the mismatch is
resolved clears the halt, and a resolved order submission clears its own halt.
In `MANUAL` mode, neither does; your application must observe the halt and call:

```python
await engine.clear_halt("instrument", instrument)   # or ("account", None)
```

`clear_halt` works in both modes and returns `True` only if a halt was actually
cleared. Because the library has no UI, `MANUAL` mode is only practical when
your application subscribes to the halt events on the event bus and surfaces
them. See [Event bus](event-bus.md).

Every halt entry and clear is written to the audit trail and emitted as an
event, regardless of configuration.
