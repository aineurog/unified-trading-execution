# Event bus

The event bus is a synchronous publish/subscribe mechanism inside the async
event loop. Adapters and the engine publish typed events; your code subscribes
to react to fills, position changes, order status, halts, and trailing updates.

It is deliberately small: no queueing, no persistence, no delivery across
processes. Everything runs in the same process and the same event loop.

## Subscribing

The engine creates a bus if you do not supply one, and attaches it to the
adapter, so every translated event flows through `engine.event_bus`.

```python
import unified_trading_execution as ute

engine = ute.Engine(adapter=adapter)


def on_fill(event: ute.FillEvent) -> None:
    fill = event.fill
    print(fill.client_order_id, fill.fill_quantity, fill.fill_price)


engine.event_bus.subscribe(ute.FillEvent, on_fill)
engine.connect()
```

To share one bus across several engines, pass it in:
`ute.Engine(adapter=adapter, event_bus=bus)`.

Subscribing to the base `ute.Event` type receives every event, because dispatch
matches with `isinstance`. Subscribers are called in registration order.
`unsubscribe(event_type, callback)` removes a callback.

## Delivery rules

- **Synchronous.** `publish` calls every matching subscriber before returning.
- **Exceptions are contained.** If a subscriber raises, the exception is logged
  and the remaining subscribers still run. A faulty subscriber cannot stop the
  engine.
- **No replay.** An event that is published before you subscribe is gone. The
  durable record of what happened is the history and audit data, not the bus;
  see [History and audit](history.md).

Keep subscribers fast. Doing blocking I/O in a subscriber blocks the event loop
that is also servicing the venue connection.

## Event types

| Event | Carries |
| --- | --- |
| `FillEvent` | The `FillRecord`. |
| `PositionUpdateEvent` | The changed `Position` leg. |
| `BalanceUpdateEvent` | The changed `Balance`. |
| `TickerEvent` | A sampled `Ticker` for an instrument with active synthetic trailing. |
| `ConnectionStateEvent` | `connected` flag on connect and disconnect. |
| `OrderPlacedEvent` | The `OrderRecord` on first sighting. |
| `OrderModifiedEvent` | The new `OrderRecord` and the previous one. |
| `OrderCancelledEvent` | The client order id and instrument. |
| `OrderStatusEvent` | The latest `OrderRecord` for an order that changed state. |
| `TrailingStateEvent` | Trailing id, instrument, position, previous and current phase, mode, current stop, reason. |
| `ReconciliationCompleteEvent` | The tuple of mismatches from a pass; empty means clean. |
| `HaltEnteredEvent` | Scope, instrument, a reason code, and detail. |
| `HaltClearedEvent` | Scope, instrument, and whether it cleared automatically or manually. |
| `AccountChangedEvent` | The venue account changed underneath the engine. |

Every event extends `Event`, which carries `event_id`, `timestamp`,
`adapter_name`, `account_id`, and an optional `correlation_id` that ties events
to the action that caused them.

## Halts and manual clearing

If you use `HaltClearMode.MANUAL`, subscribe to `HaltEnteredEvent` and surface
it in your application, then call `engine.clear_halt(...)` when the operator
acknowledges. The library has no UI, so observing the event is how a manual
halt becomes visible. See [Risk checks and halts](risk-and-halts.md).

## Audit records versus bus events

Some data is persisted rather than, or in addition to, being published:
`AuditEvent`, `ReconciliationEvent`, and `HaltEvent` are audit records written
to the state store. Read them back with the history accessors; they are not
delivered on the bus.
