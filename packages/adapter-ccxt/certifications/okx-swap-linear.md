# OKX linear swaps (demo, net account mode)

## Profile

| Field | Value |
| --- | --- |
| `exchange_id` | `okx` |
| `market_type` | `swap` |
| `subtype` | `linear` |
| `environment` | `demo` |
| `account_modes` | `{"net"}` |
| Shipped status | `sandbox_validated` |

The shipped allowlist entry is `SANDBOX_VALIDATED`, so a client can be
constructed for the demo environment. It is not yet `CERTIFIED`; that needs
sign off on the recorded run below.

## Why this profile

Kraken advertises no sandbox or demo environment at the pinned CCXT release, so
the first slice cannot be validated through a venue test environment. OKX linear
swaps provide a demo environment at the same pin, so they replace Kraken spot as
the validation substitute. Kraken spot stays a `candidate`.

## Evidence

Read against the pinned `ccxt==4.5.95` source, then proven against deterministic
fakes:

| Area | Test module |
| --- | --- |
| Client order ID mapping and order request/response translation | `tests/unit/test_orders.py` |
| Open order, trigger, snapshot, and fill translators | `tests/unit/test_reconciliation.py` |
| Adapter placement, lookup, cancel, recovery, paging, and fill joins | `tests/unit/test_okx_adapter.py` |
| Private stream translation, dedup, and supervision | `tests/unit/test_stream_events.py`, `tests/unit/test_stream_lifecycle.py` |
| Demo environment selection and market defaults | `tests/unit/test_lifecycle.py` |
| Ticker mark price | `tests/unit/test_market_data.py` |
| Shipped allowlist entry | `tests/unit/test_profiles.py` |

## Capabilities

Certified:

- `ORDER_TYPES`
- `CLIENT_ORDER_ID`
- `POSITION_IDENTITY`
- `RECONCILIATION`
- `MARKET_DATA`
- `STREAMS`

Not certified:

- `PROTECTION`: attached take profit and stop loss are separate algo orders and
  are not modeled.
- `TRAILING`: no position scoped trailing evidence.

## Environment

OKX exposes its demo environment through a simulated trading header, not a
separate demo URL. The adapter calls `set_sandbox_mode(True)` before loading
markets and does not apply the generic URL check.

`SANDBOX` is rejected for OKX: the venue provides only a demo environment. `LIVE`
is not shipped for this profile and would require its own review.

## Account mode

The profile permits only net position mode. A configuration with any other
`account_mode` (or none) is rejected in the adapter constructor before a client
is built. Hedge mode has no reviewed position identity or order targeting.

## Instruments

OKX reports `ctVal` as the contract size, and CCXT surfaces it as
`market.contractSize`. UTE quantities are venue native order amounts and
`Instrument.multiplier` is an integer, so only instruments with an integer
`ctVal` are representable. An instrument whose `ctVal` is fractional, such as
many BTC and ETH contracts, is skipped and logged rather than approximated.

## Orders

| Unified order type | CCXT payload | Parameters | Allowed time in force |
| --- | --- | --- | --- |
| `MARKET` | `market` | `clientOrderId` | `GTC` |
| `LIMIT` | `limit` with price | `clientOrderId`, `timeInForce` for non `GTC` | `GTC`, `IOC`, `FOK` |
| `STOP` | `market` | `algoClOrdId`, `triggerPrice` | `GTC` |
| `STOP_LIMIT` | `limit` with price | `algoClOrdId`, `triggerPrice` | `GTC` |

`reduce_only` is forwarded as `reduceOnly`. Trigger orders route through the
algo endpoint and ignore time in force there, so only `GTC` is accepted for
`STOP`. `STOP_LIMIT` is limited to `GTC` for the same reason.

Rejected before any venue call:

- `position_id` targeting: the profile is net mode only.
- Order level `take_profit` or `stop_loss` attachments.
- `DAY` and `GTD`, and any time in force outside the table.

A rejected submission surfaces the venue `sCode` and `sMsg` as
`InvalidOrderError`, because OKX returns a rejected order object instead of
raising. An accepted create reply carries no `state`, only the client order id,
order id, and code, so `place_order` reports `PENDING`; the next read back
reports the venue state as `OPEN`. The conformance harness accepts `PENDING` at
placement and proves the working and filled states through the read back.

## Client order IDs

Core issues a dashed UUIDv7. OKX caps `clOrdId` and `algoClOrdId` at 32
alphanumeric characters, so the adapter sends the UUID without dashes. Regular
orders use `clOrdId`; trigger orders use `algoClOrdId`. A venue echo is rewritten
back to the dashed UUID so it joins the stored record. Free text is rejected
rather than truncated, because truncation would break the round trip after a
restart.

## Reconciliation

- Open orders are read from the regular listing and the trigger listing and
  concatenated. Paging uses the venue `after` order id cursor, 50 per page; a
  full page that adds no new id, or that cannot supply the cursor, raises
  instead of returning a partial listing.
- A regular entry ignores attached stop and take profit fields, because OKX
  models them as separate algo orders. Algo orders other than `trigger`
  (`conditional`, `oco`, `move_order_stop`, `twap`, `iceberg`) are skipped.
- A trigger entry takes its stop price from the raw `triggerPx` string. An order
  price of `-1` or empty means the trigger fires a market order (`STOP`); a
  positive order price is a trigger limit (`STOP_LIMIT`).
- Fills come from `fetch_my_trades` with pagination. A trade's own client order
  id wins; otherwise the venue order id joins through open order listings, then
  closed and canceled history. A fired trigger files its fill under a child
  order, which joins to the parent through `linkedAlgoOrd` and the algo id
  listing. An unjoinable trade keeps a namespaced key and still reconciles by
  `platform_fill_id`.
- Both paginated history calls pin `maxEntriesPerRequest` to 100. CCXT's
  `fetch_paginated_call_dynamic` defaults it to 1000, and the OKX fills and
  orders history endpoints reject a larger `limit` with `51000` (parameter
  limit error). The cap is set through the call params because that is how the
  public `fetch_my_trades` and `fetch_closed_orders` methods forward it.

## Recovery

A lookup uses the remembered symbol and trigger flag to query one order by
client id, trying the trigger endpoint and then the regular endpoint. Without a
hint it scans open, closed, and canceled listings for both order kinds. Absence
is reported only when every lookup completes inside the venue seven day history
window. A submission older than that window resolves as indeterminate, not
absent. Any lookup failure raises, so an incomplete search is never reported as
absence. A snapshot is returned only when the echoed client order id matches the
submission.

## Private streams

The supervisor is certified by the recorded demo run, so the shipped profile
builds `ccxt.pro` and supervises the private channels. The capability matrix
reports `STREAMS` only while the supervisor is running.

One task per channel supervises orders, fills, balance, and positions. A failed channel retries with capped backoff and never stops the
others. The stream is reported disconnected on the first failure; after every
channel delivers again the adapter re-seeds open orders, re-reads fills since the
loss, and only then reports the stream connected, so a gap repair precedes the
current state.

A streamed order reuses the REST translator, so the 32 character venue client id
is rewritten to the dashed UUID and the raw OKX `state` drives the status. An
older update, or an exact duplicate for the same identity, is dropped; a changed
snapshot at an equal millisecond timestamp is accepted. Currencies absent from a
partial balance snapshot are not reported as zero.

Trigger order updates are not streamed. A trigger that fires mid run is
reconciled by the REST path and by the recovery repair, not by the order watch.

## Recorded demo run

Run on 2026-12-03 by the operator against the OKX demo venue, with the pinned
`ccxt==4.5.95`, on account `okx-swap-linear-demo-4fced6eaa621b4f7` in net
position mode. The selected instrument was `DOGE/USDT:USDT`, multiplier 1000.
Three passes were recorded: `--execute`, `--market-order` (which implies
execute), and `--streams`. Every check passed; no venue message or failure was
reported.

| Check | Result |
| --- | --- |
| connect | pass, demo account resolved |
| probe instrument, ticker, candles | available |
| probe balances | available, 4 currencies |
| probe positions | available, 0 open legs |
| probe open orders | available |
| probe fills | available, 10 client IDs with fills |
| probe client order ID | available, echoed on readable records |
| regular limit place, lookup, open listing | pass, read back `OPEN` |
| regular recovery | pass, `FOUND` |
| regular cancel and read back | pass, `CANCELLED` |
| trigger place, lookup, open listing | pass, read back `OPEN` |
| trigger recovery | pass, `FOUND` |
| trigger cancel and read back | pass, `CANCELLED` |
| market order place, status, fill join | pass, read back `FILLED`, one fill joined with `platform_fill_id=2504689286` |
| reduce only close place, status | pass, read back `FILLED` |
| final balances and positions | available, 0 open legs |

The create reply carried no venue state, so each placement reported `PENDING`
and the read back proved the working or filled state. That matches the Orders
section above.

A fired trigger fill was not exercised, because it needs market movement. The
`linkedAlgoOrd` join is covered by deterministic tests and stays a separate
venue step when a trigger fires during a run.

The `--streams` pass ran on the same account and instrument with a mid price of
`0.05594095`. It started the `ccxt.pro` client, placed a resting limit order and
a market order, then a reduce only market order to close.

| Check | Result |
| --- | --- |
| stream.connected | pass, supervisor running |
| stream.order_open | pass, `OPEN` |
| stream.order_cancel | pass, `OPEN,CANCELLED` |
| stream.order_filled | pass, `OPEN,PARTIALLY_FILLED,PARTIALLY_FILLED,FILLED` |
| stream.fill | pass, `platform_fill_id=2504690963` |
| stream.position | pass, one position update |
| stream.close_filled | pass, `OPEN,FILLED` |
| stream.close_fill | pass, `platform_fill_id=2504690991` |
| stream.balance | pass, 24 balance updates |
| stream.still_connected | pass, supervisor running |
| final balances and positions | available, 4 currencies, 0 open legs |

The operator confirmed no resting orders or positions remained after the run.
Every status came through the private stream, so the open, partially filled,
filled, and cancelled transitions were observed live rather than polled.

## Remaining promotion steps

To move this profile past `sandbox_validated`:

1. Sign off on the recorded demo run and the documented limitations.
2. Promote to `certified` and keep the record with the release.
