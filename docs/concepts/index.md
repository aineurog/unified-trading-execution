# Core concepts

The library separates what is portable from what is venue specific. You write
trading logic once against portable types and services; an adapter underneath
translates to and from a single platform.

```
your code
   │
   ▼
Engine / SyncEngine          risk chain · halt state machine · reconciliation
   │                         event bus · trailing manager · audit trail
   ▼
Adapter (one per venue)      translate canonical types ⇄ venue API
   │
   ▼
venue
```

Two layering rules hold throughout:

- **Core never imports an adapter.** The engine, state, risk, event, and
  trailing code know nothing about Binance, Bybit, or any other venue.
- **Adapters never import each other.** Each adapter depends only on core and
  its own vendor SDK.

Both rules are enforced by import contracts in the repository.

## The pieces

- **[Instruments and orders](instruments-and-orders.md)** — the canonical data
  types: `Instrument`, `InstrumentSpec`, `UnifiedOrder`, `OrderResult`,
  `OrderRecord`, `FillRecord`, `Position`, and `Balance`. Every field and
  validation rule lives here.
- **[The adapter interface](adapter-interface.md)** — the contract each venue
  implements, and how the engine uses it.
- **[State mirror and reconciliation](state-and-reconciliation.md)** — how the
  engine keeps a local view of orders, positions, and balances, and how it
  corrects that view against the venue.
- **[Risk checks and halts](risk-and-halts.md)** — the ordered validator chain
  every order passes, and the state machine that blocks new exposure when
  reconciliation finds drift.
- **[Event bus](event-bus.md)** — the typed, synchronous publish/subscribe
  mechanism adapters and the engine use to report what happened.
- **[Trailing stops](trailing.md)** — native venue trailing versus engine managed
  synthetic trailing, behind one API.
- **[History and audit](history.md)** — the durable record of orders, fills,
  balances, halts, and reconciliation, and how to query it.

## The engine lifecycle

The same lifecycle applies to `Engine` and `SyncEngine`:

1. **Construct.** Supply an adapter, and optionally a state store, reference
   price callback, event bus, and configuration overrides.
2. **`connect()`.** Opens the venue connection and account stream, resolves the
   account identity, binds the state store to that identity, runs an initial
   reconciliation, and restores persisted halt and trailing state.
3. **Operate.** Place, modify, and cancel orders; read positions and balances;
   attach trailing stops; subscribe to events.
4. **`ashutdown()` / `shutdown()`.** Stops the background reconciliation and
   trailing workers, then disconnects the adapter.

A background reconciliation loop runs only when
`reconcile_interval_seconds` is set. A reconnect always triggers an immediate
reconciliation regardless.
