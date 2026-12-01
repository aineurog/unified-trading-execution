# Examples

Worked examples for the tasks you will do most often. The runnable files live in
the [`examples/`](https://github.com/aineurog/unified-trading-execution/tree/main/examples)
directory of the repository. Each snippet below assumes an `engine` that has
been constructed and connected as shown in the [quickstart](quickstart.md).

## Place and track an order

`place_order` returns an `OrderResult`. Poll `get_order` for later state, or
subscribe to `OrderStatusEvent` to be notified.

```python
order = ute.UnifiedOrder(
    instrument=btc,
    order_type=ute.OrderType.LIMIT,
    side=ute.OrderSide.BUY,
    quantity=Decimal("0.001"),
    price=Decimal("50000"),
    time_in_force=ute.TimeInForce.GTC,
)
result = await engine.place_order(order)

current = await engine.get_order(result.client_order_id)
if current is not None:
    print(current.status, current.filled_quantity)
```

## Subscribe to fills

```python
def on_fill(event: ute.FillEvent) -> None:
    fill = event.fill
    print(
        fill.client_order_id,
        fill.fill_quantity,
        fill.fill_price,
        fill.fee_amount,
        fill.fee_currency,
    )

engine.event_bus.subscribe(ute.FillEvent, on_fill)
```

An order id can receive several fills. Use `platform_fill_id` to tell them apart.
See [Event bus](concepts/event-bus.md) for the full list of events.

## Inject a reference price

The fat finger check compares order prices against a reference price you
provide. The callback must be synchronous and must not perform I/O; it can read
a value your own market data pipeline keeps in memory.

```python
prices: dict[str, Decimal] = {}

def reference_price(instrument: ute.Instrument) -> Decimal | None:
    return prices.get(str(instrument))

engine = ute.Engine(adapter=adapter, get_reference_price=reference_price)
```

Return `None` when no price is available; the check is then skipped with a
logged warning rather than blocking the order.

## Handle a halt

Subscribe to halt events so your application can surface them. In manual clear
mode, your code must call `clear_halt` after the operator acknowledges.

```python
def on_halt(event: ute.HaltEnteredEvent) -> None:
    print(f"HALTED scope={event.scope} instrument={event.instrument} reason={event.reason}")
    # Surface this to an operator. Closing orders remain allowed.

engine.event_bus.subscribe(ute.HaltEnteredEvent, on_halt)

# Later, after the operator acknowledges:
await engine.clear_halt("instrument", instrument)
```

See [Risk checks and halts](concepts/risk-and-halts.md) for what a halt blocks.

## Configure a trailing stop

```python
from unified_trading_execution.trailing import (
    ProtectionLevel,
    ProtectionLevelType,
    TrailingBasis,
    TrailingMode,
    TrailingOffsetType,
    TrailingRequest,
    TrailingSpec,
)

state = await engine.trailing.attach(
    TrailingRequest(
        instrument=btc_perp,
        spec=TrailingSpec(
            offset_type=TrailingOffsetType.PERCENT,
            offset=Decimal("2"),
            basis=TrailingBasis.MARK,
            initial_stop=ProtectionLevel(
                type=ProtectionLevelType.PERCENT, value=Decimal("5")
            ),
        ),
        mode=TrailingMode.AUTO,
    )
)
```

See [Trailing stops](concepts/trailing.md) for modes, activation, ATR, and
cancellation.

## Build a custom synthetic order type

The core primitives let you build order behaviour the venues do not provide
natively. You own the running process; combine the engine's methods with your
own logic and the event bus.

A simple example is a time based entry: watch your own price feed, then submit a
market order when your condition holds. A bracket is a market entry followed by
reduce only stop and take profit orders, or a single order with attached
`take_profit` and `stop_loss`. To cancel the bracket, cancel the working legs by
their client order ids.

```python
async def enter_on_breakout(engine, instrument, level: Decimal) -> None:
    while prices.get(str(instrument), 0) < level:
        await asyncio.sleep(0.5)

    await engine.place_order(
        ute.UnifiedOrder(
            instrument=instrument,
            order_type=ute.OrderType.MARKET,
            side=ute.OrderSide.BUY,
            quantity=Decimal("0.001"),
            time_in_force=ute.TimeInForce.IOC,
            client_tag="breakout-entry",
        )
    )
```

Keep such logic outside the adapter. The adapter only translates orders; it does
not decide when to send them.

## Query history

```python
from datetime import UTC, datetime, timedelta

since = datetime.now(tz=UTC) - timedelta(days=1)
orders = await engine.get_order_history(start=since)
fills = await engine.get_fill_history(instrument=btc, start=since)
halts = await engine.get_halt_events(start=since)
```

See [History and audit](concepts/history.md) for every accessor.
