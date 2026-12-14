# Deribit linear swaps (testnet)

## Profile

| Field | Value |
| --- | --- |
| `exchange_id` | `deribit` |
| `market_type` | `swap` |
| `subtype` | `linear` |
| `environment` | `sandbox` |
| `account_modes` | `{"net"}` |
| Shipped status | `certified` |

Deribit provides a testnet reached with `set_sandbox_mode(True)` against
`test.deribit.com` for REST and the testnet WebSocket host for private
streams. There is no separate demo trading flag, and `live` is not shipped.

## Why this profile

Deribit's USDC margined perpetuals diverge enough from the unified default to
warrant its own behavior module: regular and trigger orders share one order
space, the client order id travels in the venue `label` field while the
unified `clientOrderId` is always empty, position rows carry no id or open
time, balance summaries do not satisfy a simple free plus used total, and
there is no position stream channel. Recorded here at `certified`.

## Evidence

Read against the pinned `ccxt==4.5.95` source and raw payloads, then proven
against deterministic fakes and the recorded testnet runs below:

| Area | Test module |
| --- | --- |
| Client order ID codec, request shape, status map, environment gate | `tests/unit/test_deribit_adapter.py` |
| Order space, trigger lifecycle, cancel and recovery | `tests/unit/test_deribit_adapter.py` |
| Position identity, position normalization, balance normalization | `tests/unit/test_deribit_adapter.py` |
| Fill joins through the venue order id map and restart backfill | `tests/unit/test_deribit_adapter.py` |
| Protection helpers, ownership ids, trigger basis, entry parsing | `tests/unit/test_deribit_protection.py` |
| Protection set, reprice, clear, mirror exclusion, trigger history cancel | `tests/unit/test_deribit_adapter.py` |
| Stream channel selection and balance entry normalization | `tests/unit/test_deribit_adapter.py` |
| Venue behavior contract cases | `tests/contract/test_venue_behavior.py` |
| Testnet conformance harness | `conformance/deribit_swap_linear_sandbox.py` |
| Shipped allowlist entry | `tests/unit/test_profiles.py`, `tests/unit/test_catalog_default_deny.py` |

The raw venue contract is consolidated in `not_push/ccxt/DERIBIT_FINDINGS.md`.

## Capabilities

Certified at `certified`:

- `ORDER_TYPES`
- `CLIENT_ORDER_ID`
- `POSITION_IDENTITY`
- `RECONCILIATION`
- `MARKET_DATA`
- `PROTECTION`
- `TRAILING`
- `STREAMS`

Position protection uses two owned reduce only market on trigger legs per
position, a `stop_market` and a `take_market`, on a `last` or `mark` trigger
basis. Synthetic trailing runs in core over that protection. Both were
exercised end to end by the recorded `--protection` and `--trailing` runs.
The venue offers no certified native trailing surface.

## Environment

`set_sandbox_mode(True)` routes REST to `test.deribit.com` and WebSocket
traffic to the testnet socket. The shipped profile is `sandbox`; `live` is not
shipped and would need its own review.

## Account mode

The profile permits only `net` account mode. One way mode keeps exactly one
signed position per instrument, so the position leg identity can be derived
from the symbol and side. A direction flip produces a new leg id, which
detaches the protective legs placed for the old side instead of leaving them
attached to the flipped position.

## Instruments

Deribit linear contracts are USDC margined perpetual swaps. The pinned venue
reports `expiration_timestamp` as a year 3000 sentinel on every perpetual,
which CCXT copies into `expiry`; the behavior clears `expiry` on swap markets
before instrument resolution so the shared swap rules apply. Contract sizes
such as `0.0001` map as exact `Decimal` multipliers.

## Orders

| Unified order type | CCXT payload | Parameters | Allowed time in force |
| --- | --- | --- | --- |
| `MARKET` | `market` | `label` | `GTC` |
| `LIMIT` | `limit` with `price` | `label`, `timeInForce` for non `GTC` | `GTC`, `IOC`, `FOK` |
| `STOP` | `market` with `stopLossPrice` | `label` | `GTC` |
| `STOP_LIMIT` | `limit` with `price` and `stopLossPrice` | `label` | `GTC` |

CCXT maps `stopLossPrice` to the venue `stop_market` and `stop_limit` trigger
types carrying a `trigger_price`; the venue defaults the trigger basis to
`last_price` and the adapter does not override it for user stops. Trigger
orders rest in the same order space as regular orders with
`order_state="untriggered"`. `reduce_only` is forwarded as `reduceOnly`.
Rejected before any venue call: `position_id` targeting because the profile
is net account mode only, order level `take_profit` or `stop_loss`
attachments, and any time in force outside the table.

## Client order IDs

Core issues a dashed UUIDv7. Deribit echoes `label` verbatim and accepts up to
64 characters, so the adapter sends the 32 lowercase hex characters of the
UUID — reversible so a venue echo joins the stored record after a restart.
Free text is rejected rather than truncated. Protection legs carry
deterministic 28 character `ute` labels built from the position id hash, the
side mask, and a hash of the trigger prices and bases. User order ids cannot
collide with that shape because a UUID is sent as plain hex.

## Trigger lifecycle

Regular and trigger orders share one order space. A resting trigger reports
`untriggered`; when it fires it transitions in place to `triggered` under the
same order id with its label retained, and `triggered` maps to `OPEN` until
the lifecycle reaches a terminal state. Fill rows carry no label, so fills
join through the venue order id map built from open orders and order history.

A cancelled untriggered trigger is absent from `get_order_state` and the order
history listings. `get_trigger_order_history` is the only surface that reports
it, matched on `trigger_order_id` because those rows carry no label; the row
with the latest timestamp wins and `cancelled` or `rejected` is terminal. A
repeated cancel returns the cancelled state without issuing a second venue
cancel.

## Reconciliation

- Open orders read `get_open_orders_by_currency` per settlement currency when
  no symbol is pinned, because the unified listing cannot select a currency on
  its own; a pinned symbol uses the unified call. Owned protection legs are
  skipped so they never enter the order mirror or stream.
- Finished history reads `get_order_history_by_instrument` or
  `get_order_history_by_currency` with `include_unfilled=True`, because
  filled, cancelled, and cancelled untriggered rows share one space and keep
  the `label` echo.
- Position rows report `size` in quote units while `size_currency` carries the
  base amount, and `direction` reports `zero` for flat instruments. Rows are
  normalized from `size_currency` (falling back to `delta`) with the magnitude
  taken from the signed value, flat rows are dropped, and the leg id is
  synthesized as `<symbol>:<side>` because no venue id or open time exists.
- Positions that report direction `zero` are filtered before parsing.
- Balances are rebuilt on a margin basis: `free` is `available_funds`, `used`
  is `initial_margin` plus `open_orders_margin` plus `locked_balance`, and
  `total` is their sum, so the venue's equity including unrealized profit and
  loss is not forced into the free and used split.
- Fills read `fetch_my_trades` per candidate symbol and join through the
  venue order id map built from the session refs, open orders, and order
  history when needed. Trade rows carry no client id. On a flat book in a
  fresh session, finished order history supplies the candidate symbols; the
  recorded `--restart-backfill` run proves both the open fill and the fired
  trigger fill join after a restart.

## Recovery

A lookup scans the open listing first and then order history, matching the
echoed `label`. When the session remembers the venue id and symbol,
`get_order_state` is preferred because it serves every lifecycle state that it
reports, including cancelled orders. A cancelled untriggered trigger resolves
through the trigger order history when the listings do not surface it.
Absence is reported only when the open and history lookups complete; a lookup
failure raises, so an incomplete search is never reported as absence. A
snapshot is returned only when the echoed client order id matches the
submission.

## Private streams

The profile certifies `STREAMS`, so the shipped configuration builds
`ccxt.pro` and supervises the private channels. The order and trade channels
and the balance watch deliver live updates; the recorded `--streams` run
observed order open, cancel, and fill transitions, both fill joins, and
balance pushes.

Channel limits, verified against raw payloads:

- **Positions** — the pinned class exposes no `watch_positions` method for
  Deribit, so `supports_position_stream` returns `False` and REST
  `fetch_positions` stays authoritative. The conformance harness prints an
  expected `SKIP` for the position check.
- **Balance** — the balance watch covers the configured currencies (BTC, ETH,
  SOL, and USDC by default) and pushes accumulated per currency summaries as
  changes occur. Each push is normalized on the same margin basis as the REST
  path and publishes only the currency it names, never treating the partial
  snapshot as evidence about other currencies.
- **Orders and trades** — carry lifecycle and fill updates on the shared
  order space, so resting trigger states and fired fills stream through the
  same translation as REST.

## Recorded testnet runs

Run by the operator against the Deribit testnet at the pinned `ccxt==4.5.95`,
through `conformance/deribit_swap_linear_sandbox.py`, on the recorded
account `deribit-swap-linear-sandbox-4029dcbface163c2`.

Read only and `--execute --market-order` — connect, instrument resolution,
ticker with mark, candles, balances across 14 currencies, position, order, and
fill probes, regular limit place, lookup, open listing, recovery, cancel with
read back, trigger place, lookup, open listing, recovery, cancel with read
back, market order fill join, and reduce only close: all checks passed on
`BTC/USDC:USDC` with multiplier `0.0001`.

`--protection` — opened a long and then a short position and exercised the
protection contract end to end on both sides: read empty, set stop, set take
profit while keeping the stop, confirm protective orders stay out of the order
mirror, clear each side, read empty again, and close the position.

`--trigger-fire` — opened a position with a stop and take profit bracket,
waited for one leg to fire, and joined the fill to the trigger client id; the
first run fired through the take leg, which exposed the cancelled trigger
cleanup path. After the cancel resolution fix at `3aa0f4c`, the pass was run
again and fired through the stop leg, joined the fill to its client id, and
finished flat without a cleanup error.

`--trailing` — opened one position, attached a synthetic trail with a static
take profit through the real core manager, confirmed the stop and take profit
on the venue, ratcheted the stop while preserving the take profit, and
cancelled with a clear.

`--restart-backfill` — opened a position, rested a reduce only stop limit and
a take profit, disconnected the adapter, reconnected a fresh adapter with no
session state, let the venue resolve the trigger while down, and proved both
the open fill and the fired trigger fill backfill through the order history
label echo.

`--streams` — built the client from `ccxt.pro`, confirmed the supervisor was
running, then observed order open, cancel, and filled states, the fill and
close fill joins, five balance events, the expected position `SKIP`, and the
supervisor still connected at the end.

Every run finished flat with no open positions and no resting orders.

## Promotion record

Promoted into the shipped allowlist at `certified` on 2026-12-14, after the
recorded testnet runs above covered every harness pass including the corrected
trigger fire run and the stream pass. A live profile needs its own review and
a test with real funds.
