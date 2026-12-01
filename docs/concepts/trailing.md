# Trailing stops

The trailing subsystem moves a stop as price advances, so a winning position is
protected without manual intervention. It sits behind `engine.trailing` and
offers one API whether the venue runs the trail or the engine does.

Import the trailing types from their subpackage:

```python
from unified_trading_execution.trailing import (
    ProtectionLevel,
    ProtectionLevelType,
    TrailingBasis,
    TrailingConfig,
    TrailingMode,
    TrailingOffsetType,
    TrailingRequest,
    TrailingSpec,
)
```

## Two execution modes

`TrailingMode` selects how a trail is executed:

- **`NATIVE`** — the venue holds a native trailing stop and keeps it updated. Fewer
  round trips, and protection survives the engine being down.
- **`SYNTHETIC`** — the engine polls a price snapshot and reprices position
  protection itself. Used when the venue has no native trail, or cannot express
  the requested offset, basis, or activation.
- **`AUTO`** — request only. The manager routes to native when the adapter's
  capability allows it and falls back to synthetic otherwise. A resolved
  `TrailingState` always carries `NATIVE` or `SYNTHETIC`, never `AUTO`.

## Describing a trail

A `TrailingRequest` names the instrument, an optional `position_id`, the mode,
and a `TrailingSpec`.

| `TrailingSpec` field | Meaning |
| --- | --- |
| `offset_type` | Unit of the distance: `PRICE`, `PERCENT`, or `ATR`. |
| `offset` | The distance. A percent must be between 0 and 100. |
| `basis` | Price the trail follows: `LAST`, `MARK`, `MID`, `BID`, or `ASK`. |
| `activation` | When trailing starts: `IMMEDIATE`, `PRICE`, or `PROFIT_PERCENT`. |
| `activation_price` / `activation_profit_percent` | The activation threshold for the matching mode. |
| `initial_stop` | Optional static stop placed at attach, even before activation. |
| `take_profit` | Optional static take profit, written once and never trailed. |
| `step` | Minimum improvement before repricing. |
| `atr_period`, `atr_timeframe` | Required when any ATR value is used. |

Rules that depend only on these fields are enforced when the spec is built. A
percent offset must be below 100. `IMMEDIATE` forbids an activation price or
profit percent. `PRICE` requires `activation_price` and forbids
`activation_profit_percent`. `PROFIT_PERCENT` requires a percent between 0 and
100 and forbids `activation_price`. ATR values require both `atr_period` and
`atr_timeframe`, and ATR must not be set otherwise.

## Attaching

```python
state = await engine.trailing.attach(
    TrailingRequest(
        instrument=btc_perp,
        spec=TrailingSpec(
            offset_type=TrailingOffsetType.PERCENT,
            offset=Decimal("2"),
            basis=TrailingBasis.MARK,
            activation=TrailingActivation.IMMEDIATE,
            initial_stop=ProtectionLevel(
                type=ProtectionLevelType.PERCENT, value=Decimal("5")
            ),
        ),
        mode=TrailingMode.AUTO,
    )
)
print(state.phase, state.current_stop)
```

`attach` resolves the position leg on the instrument, so the position must be
open. A leg may have only one active trailing state; attaching a second raises
`TrailingStateError`. The returned `TrailingState` records the resolved mode,
side, entry price, quantity, current stop, and any native id.

If the requested trail already exists on the venue, the manager applies a
takeover rule. Pass `take_over_existing_protection=True` to replace protection
it did not create.

## Reading and managing

```python
state = await engine.trailing.get(trailing_id)
active = await engine.trailing.list(instrument=btc_perp, active_only=True)
await engine.trailing.cancel(trailing_id, clear_protection=True)
```

`cancel` moves the state to `CANCELLED`. With `clear_protection=True`, it
removes only the protection sides whose current venue value still matches the
level this state last wrote.

## Phases

| Phase | Meaning |
| --- | --- |
| `ARMING` | Attached, activation not yet reached. |
| `ARMED` | Active and trailing. |
| `TRIGGERED` | The stop has fired. |
| `DONE` | Finished cleanly after a trigger. |
| `CANCELLED` | Cancelled by you. |
| `DEGRADED` | Still active, but a fetch or reprice is failing. |
| `FAILED` | Could not continue. |

Each phase change, and each reprice, publishes a `TrailingStateEvent`. See
[Event bus](event-bus.md).

## Persistence and restart

Trailing state is persisted and rehydrated during `connect()`. A restart does
not lose an attached trail. `TrailingConfig` tunes polling, ATR refresh,
failure thresholds, and rearm behaviour:

```python
engine = ute.Engine(
    adapter=adapter,
    trailing_config=TrailingConfig(poll_interval_seconds=0.5, rearm_on_reconnect=True),
)
```

Synthetic trailing needs ticker data, so the adapter must implement
`fetch_ticker`. ATR modes additionally need `fetch_candles`. Native trailing
requires the adapter to implement the native trailing methods. Capability is
checked before routing, so an unsupported request raises
`TrailingNotSupportedError` rather than silently degrading.
