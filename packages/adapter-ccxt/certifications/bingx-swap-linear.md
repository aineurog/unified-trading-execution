# BingX linear swaps (demo)

## Profile

| Field | Value |
| --- | --- |
| `exchange_id` | `bingx` |
| `market_type` | `swap` |
| `subtype` | `linear` |
| `environment` | `demo` |
| `account_modes` | `{"net"}` |
| Shipped status | `certified` |

BingX's only endpoint set that is not live is the demo environment
(`open-api-vst.bingx.com`), reached with `set_sandbox_mode(True)`; private
streams authenticate on the demo WebSocket host with the API key and secret
only. The demo account settles in VST, not USDT. The profile stays demo only;
a live profile needs its own review.

## Why this profile

BingX offers a real demo environment at the pinned `ccxt==4.5.95` release, so
linear swaps can be validated without live funds. The venue diverges enough
from the unified default — a single order space where the venue derives the
order type, parent to child trigger firing, `trade/fillHistory` fill joins,
owned reduce only protection legs, and a venue balance shape CCXT parses
incorrectly — to warrant its own behavior module, recorded here at
`certified`.

## Evidence

Read against the pinned `ccxt==4.5.95` source and raw WebSocket payloads,
then proven against deterministic fakes and the recorded demo runs below:

| Area | Test module |
| --- | --- |
| Client order ID codec, request shape, status map, profile gate | `tests/unit/test_bingx_adapter.py` |
| Order spaces, trigger lifecycle, position identity, protection legs | `tests/unit/test_bingx_adapter.py` |
| Fill joins through `trade/fillHistory`, restart backfill, stream translation | `tests/unit/test_bingx_adapter.py` |
| Balance normalization for the VST wallet and stream rows | `tests/unit/test_bingx_adapter.py` |
| Venue behavior contract cases | `tests/contract/test_venue_behavior.py` |
| Demo conformance harness | `conformance/bingx_swap_linear_demo.py` |
| Shipped allowlist entry | `tests/unit/test_profiles.py`, `tests/unit/test_catalog_default_deny.py` |

The raw venue contract is consolidated in `not_push/ccxt/BINGX_FINDINGS.md`
with the `not_push/ccxt/probe_bingx_*.py` probes that captured it.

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

Position protection uses owned reduce only market on trigger legs with
derived client ids, bound at the position level with a `last` or `mark`
trigger basis. Synthetic trailing runs in core over that protection. Both
were exercised end to end by the recorded `--protection` and `--trailing`
demo runs below. The venue itself offers no trailing surface: every trailing
parameter variant silently produces a plain trigger market order, so
`TRAILING` certifies the synthetic path only.

## Environment

BingX provides only a demo environment; there is no separate sandbox URL and
no live profile. The adapter calls `set_sandbox_mode(True)` before loading
markets for both the `DEMO` and `SANDBOX` profile environments; `LIVE` is not
shipped. The demo margin currency is VST: balance rows are VST denominated,
and the balance stream labels its wallet row `USDT` even though the values
are the VST wallet. The venue balance normalization strips that alias so a
stream or REST row never reports a phantom USDT balance.

## Account mode

The profile permits only `net` account mode. The venue enforces one-way mode
itself: `positionSide=LONG|SHORT` is rejected with "can only be BOTH", and a
hedge toggle exists on the venue side but is not reviewed. Position
protection is gated on `account_mode=="net"` and a futures instrument.

## Instruments

BingX linear contracts are USDT margined perpetual swaps; on demo the margin
currency is VST. The pinned catalog lists 1299 linear swaps and every one has
an integral `contractSize`, so there is no fractional multiplier gap. Order
amounts are in contracts and the adapter converts through the instrument
multiplier like every other venue.

## Orders

| Unified order type | Venue order type | Parameters | Allowed time in force |
| --- | --- | --- | --- |
| `MARKET` | `MARKET` | `clientOrderId` | `GTC` |
| `LIMIT` | `LIMIT` | `clientOrderId`, `timeInForce` for non `GTC` | `GTC`, `IOC`, `FOK` |
| `STOP` | `TRIGGER_MARKET` | `clientOrderId`, `stopPrice` | `GTC` |
| `STOP_LIMIT` | `TRIGGER_LIMIT` | `clientOrderId`, `stopPrice`, `price` | `GTC` |

Regular and trigger orders share one order space; there is no separate
trigger listing. The venue derives the order type from the request fields —
`stopPrice` with a price produces a trigger limit, `stopPrice` alone a
trigger market — so the adapter sends the unified `market`/`limit` type plus
`triggerPrice` and no namespace flag. Trigger orders carry
no time in force of their own; the spawned child executes at market, so only
`GTC` is honest for stops. `workingType` maps `MARK_PRICE` to a `mark`
basis and `CONTRACT_PRICE` to `last`.

## Client order IDs

Core issues a dashed UUIDv7. BingX accepts an arbitrary `clientOrderId` on
both regular and trigger orders and echoes it as `clientOrderID` and
`clientOrderId`. The adapter sends a reversible 32-hex encoding of the UUID
bytes and rewrites venue echoes back to the dashed form so they join the
stored record after a restart. Free text is rejected rather than truncated.

## Trigger lifecycle

A resting trigger fires into a child order, the same parent to child model
Gate uses:

- The child gets a new order id, executes at market, and inherits the
  parent's client order id, so ownership marking survives the fire.
- The child order row and its fill rows carry `triggerOrderId` pointing back
  at the parent.
- `fetch_order(parent_id)` resolves to the child after firing; the parent
  reaches the terminal `TRIGGERED` status on the order stream.
- The order channel emits the child `FILLED` push (`ti` = parent id, `c` =
  the shared client id) before the parent `TRIGGERED` push.

## Reconciliation

- Open orders are read from the single order space with
  `fetch_open_orders`.
- History reads `fetch_orders` (the venue `fullOrder` listing), because the
  v2 `allOrders` listing omits filled market orders. The listing is bounded
  and filtered client side by the lookback timestamp, and an entry without a
  parseable timestamp is kept rather than silently dropped.
- `fetch_order`/`trade/order` returns `109421` on filled orders and
  transiently right after a cancel, so single order reads fall back to the
  open and finished listings; a cancel read back retries and then scans.
- Position entries carry the real venue `positionId`; no identity is
  derived.
- Fills come from the raw `trade/fillHistory` endpoint rather than
  `fetch_my_trades`, which lacks both the client order id and the trade id.
  `fillHistory` rows carry `tradeId`, `clientOrderID` (capital D), `orderId`,
  and `triggerOrderId`; a fired trigger's fill joins through the child
  `orderId`. Fill timestamps arrive as ISO-8601 strings with an offset, not
  epoch milliseconds, and are parsed accordingly.
- After a restart with no session state, the fill backfill discovers fill
  symbols from the order listing and reads `fillHistory` over the lookback
  window; the recorded `--restart-backfill` run proves both the regular and
  the fired trigger fills join to their client ids.

## Recovery

A lookup tries the single order endpoint first and falls back to the open
and finished listings when the venue answers `109421`. Absence is reported
only when every lookup completes; any lookup failure raises, so an
incomplete search is never reported as absence.

## Private streams

The profile certifies `STREAMS`, so the shipped configuration builds
`ccxt.pro` and supervises the private channels. Order lifecycle — including
resting trigger `NEW`/`CANCELED`, fired child `FILLED`, and parent
`TRIGGERED` — and per fill pushes stream live; the recorded `--streams` and
`--trigger-fire` passes observed them on the demo venue.

Channel limits, verified against raw payloads:

- **Positions** — the channel pushes deltas only (`positionAmt`,
  `entryPrice`, `unrealizedPnl`, isolated wallet, cumulative realized PnL)
  with no `positionId`, no mark price, and no leverage. Publishing would
  fabricate identity; every delta is dropped and REST `fetch_positions`
  stays authoritative.
- **Balance** — the channel pushes `{a, wb, cw, bc}` wallet rows on balance
  mutations. `wb` is the wallet balance, `cw` the available margin, `bc` the
  bonus amount; the `a` asset label says `USDT` even on the VST wallet, so
  the venue normalization rebuilds free/used/total from the margin fields
  and pins the currency instead of trusting the label. REST
  `fetch_balance` stays the authoritative equity read because the unified
  venue parse drops the fields entirely.
- **Fills** — `my_trades` pushes carry no trade id (`id=None` unified), so
  the stream synthesizes a deterministic composite id from the order id,
  side, timestamp, price, and quantity.
- **Subscription order** — all private channels share one subscription hash
  at the pinned release, and a `watch_balance` that subscribes after the
  order channels can stall silently. The adapter creates the balance
  channel first as a workaround; REST `fetch_balance` remains authoritative
  if the stream flakes.

Trigger orders are covered by the shared order channel for lifecycle events
and by the REST reconcile path for state; there is no separate trigger
channel. Public market data channels are out of scope; market data is REST.

## Recorded demo runs

Run by the operator against the BingX demo environment at the pinned
`ccxt==4.5.95`, through `conformance/bingx_swap_linear_demo.py` on a linear
USDT swap with the quantity raised to venue minimums.

Read only and `--execute --market-order` — connect, instrument resolution,
ticker/candle/balance/position/order/fill probes, regular limit and trigger
place, lookup, open listing, submission recovery, and cancel with read back,
market order fill join, and reduce only close: all checks passed. Cancel
read back retries absorb the venue's transient `109421` right after a cancel.

`--streams` — the supervisor published order open/cancel/fill transitions,
fill ids, position, and balance events live before exit.

`--protection` — opened one market position at mid `0.04813`, then exercised
the protection contract end to end: read empty, set a stop at `0.04332`, set
a take profit at `0.05294` while preserving the stop, confirm the legs stay
out of the order mirror, clear each side, and read empty again.

`--trailing` — opened one market position at mid `0.04712`, attached a
synthetic trail through the real core manager, and ratcheted the stop to
`0.04760` while preserving the take profit at `0.05056`.

`--trigger-fire` — opened a position, rested a reduce only trigger at
`0.04805`, waited for the venue to fire it into the child order, and joined
the fill back to the client id; the position closed flat.

`--restart-backfill` — opened a position, rested a trigger at `0.04807`,
disconnected the adapter entirely, reconnected a fresh adapter with no
session state, let the venue resolve the trigger while down, and proved both
the regular fill and the fired child fill backfill through `fillHistory`.

Every run finished flat with no positions and no owned protection legs, and
the operator confirmed on the venue UI that no resting orders remained after
the last run.

## Promotion record

Promoted into the shipped allowlist at `certified` on 2026-12-11, after the
recorded demo runs above and operator sign off, including the venue UI
check for residual resting orders. A live profile needs its own review and a
test with real funds; hedge account mode stays rejected until it has its own
position identity review.
