# State mirror and reconciliation

The venue is always authoritative for positions and balances. The engine keeps
a local mirror of that state for fast reads and for detecting drift, but it
never treats the mirror as more correct than the venue.

## The mirror

The mirror is updated in real time from the adapter's event stream: fills,
position changes, and balance changes. It is not a polling cache. It is backed
by three logical stores:

- `orders` — the current snapshot per `client_order_id`.
- `order_history` — an append only record of every order state transition.
- `reconciliation_state` — key/value persistence for the fill watermark.

Direct read methods return the mirror immediately:

```python
positions = engine.get_positions(instrument)     # all legs for the instrument
net = engine.get_net_position(instrument)        # netted leg, or None
balance = engine.get_balance("USDT")             # Balance, or None
```

After `connect()`, the mirror is seeded from the venue so these reads reflect
venue truth before the first reconciliation. Until then they may be empty.

## The state store

Storage sits behind the `StateStore` interface. `SQLiteStateStore` is the
default backend: a plain, inspectable SQLite file, sufficient because a single
engine instance is the only writer to its own mirror.

If you do not pass a store, the engine creates one on first `connect()` at:

```
./unified_trading_execution_data/<platform>_<account>.db
```

The path is relative to the working directory and the platform and account
segments are slugified, for example
`./unified_trading_execution_data/bybit_acct123.db`. To control the location,
pass your own store:

```python
engine = ute.Engine(
    adapter=adapter,
    state_store=ute.SQLiteStateStore("path/to/store.db"),
)
```

The resolved path is readable at runtime through `engine.state_store.path`, so
your own tooling can inspect or back it up.

A store is bound to one platform and one account. On connect the engine resolves
the canonical account identity and calls `bind_owner(platform_name, account_id)`.
Reusing a bound store for a different platform or account raises
`StateStoreOwnershipError` rather than mixing two accounts in one file.

## Reconciliation

A reconciliation pass compares the local mirror against a fresh pull from the
venue. It runs:

- **Immediately after any reconnect.** This is the highest risk window for
  drift.
- **Periodically**, only if `reconcile_interval_seconds` is set. The default is
  on; pass `None` to disable the periodic pass.
- **On demand**, by calling `await engine.reconcile()`.

A single lock serialises passes so a periodic pass and a reconnect pass never
overlap.

### What is compared

Positions, balances, and open orders are always compared as full current
snapshots. Fills are compared within a watermark window: the engine persists a
`last_clean_through` timestamp and only compares fills newer than it, so a
previously reconciled fill is never disturbed. The watermark advances only after
a fully clean pass.

Each fetch in a pass has one of three outcomes:

- **Not supported** — the adapter does not implement that fetch. The dimension
  is skipped and compared as absent.
- **Failure** — any other exception aborts the pass before any mutation and
  raises `ReconciliationError`. A transient error is never mistaken for
  "no drift".
- **Success** — the dimension is compared normally.

### Mismatch handling

| Case | Handling |
| --- | --- |
| Position quantity mismatch, including presence or absence | Overwrite the local leg from the venue. Halts new exposure on that instrument. Logs the discrepancy to the audit trail. |
| Balance mismatch, including presence or absence | Overwrite from the venue. Halts new orders account wide. Logs. |
| Orphan order on the venue, unknown locally | Import it into the mirror and log it as an anomaly. No halt. |
| Orphan order in the mirror, absent on the venue | Remove it from the open mirror; the append-only history keeps the lifecycle. Logs. No halt. |
| Partial fill discrepancy on one order | Correct the fill from the venue within the watermark window, then recalculate the affected position. No halt. |

Only position and balance mismatches halt, because they are evidence that
account state drifted. Orphan orders and fill discrepancies are corrected
without halting. See [Risk checks and halts](risk-and-halts.md) for what a halt
blocks and how it clears.

Every pass emits a reconciliation event and writes an audit record.
