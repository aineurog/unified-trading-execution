# OKX linear swaps (demo, net account mode)

## Profile

| Field | Value |
| --- | --- |
| `exchange_id` | `okx` |
| `market_type` | `swap` |
| `subtype` | `linear` |
| `environment` | `demo` |
| `account_modes` | `{"net"}` |
| Shipped status | `certified` |

The shipped allowlist entry is `CERTIFIED`, signed off on 2026-12-04 after the
recorded demo runs below. It stays demo only; live funds need their own review.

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
| Position protection id, order shape, and entry parsing | `tests/unit/test_protection.py` |
| Adapter protection set, get, clear, and failure handling | `tests/unit/test_okx_protection.py` |
| Protection contract cases | `tests/contract/test_position_protection.py` |
| Synthetic trailing routing, attach, ratchet, cancel, restart, and matrix gate | `tests/unit/test_okx_trailing.py` |
| Shipped allowlist entry | `tests/unit/test_profiles.py` |

## Capabilities

Certified:

- `ORDER_TYPES`
- `CLIENT_ORDER_ID`
- `POSITION_IDENTITY`
- `RECONCILIATION`
- `MARKET_DATA`
- `PROTECTION`
- `TRAILING`
- `STREAMS`

`PROTECTION` is certified by the recorded `--protection` run and `TRAILING` by
the recorded `--trailing` run below. Native position scoped trailing stays
unsupported; the certified trailing is synthetic over the owned protection.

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

## Position protection

OKX has no position TP/SL endpoint at the pinned release. Protection is
expressed as owned algorithm orders on the venue: `conditional` for one side and
`oco` for both, with `closeFraction="1"` so a trigger closes the whole net
position. The venue accepts `closeFraction` only for reduce only futures or swap
orders in net mode, and only for market execution on trigger, so the adapter
rejects a limit trigger before any venue call.

Every identifier is derived from the position and its sides, so a read or clear
after a restart finds the adapter's own orders without local state. The id is
`ute`, the first 16 hex characters of the position id hash, a side mask, and a
short content hash, all alphanumeric and under the 32 character `algoClOrdId`
cap. A protective order never enters the order mirror.

Set reads the live position, merges the requested side with any owned side the
caller did not mention, cancels every owned order, confirms the owned set is
empty, and places one `oco` or `conditional`. A missing or flat position cancels
owned protection and raises `OrderNotFoundError` instead of placing. Clear
removes only the named sides; when a kept side shares an `oco` and the position
is open it is re-placed as a `conditional`, and a flat position cancels owned
orders and places nothing. Get returns `None` for a flat or absent leg and raises
when two owned orders claim the same side. Before cancelling, set and partial
clear check every remaining trigger against a fresh quote, so a stop on the
wrong side of the market is refused while the position keeps its protection
instead of losing it to a venue rejection.

The trigger basis may be `last` or `mark`; any other basis is omitted so the
venue default applies. Certified by the recorded `--protection` run below.

## Trailing

No native position scoped trail is proven: OKX `move_order_stop` is not
translated, so `native_trailing` stays unsupported. Core auto routing therefore
sends a trailing request on this profile to synthetic mode with reason
`native_unsupported`.

Synthetic trailing adds no OKX specific adapter code. It writes the stop through
`modify_position_tpsl`, which merges the requested side with the owned side and
re-places one `oco`, so a static take profit is preserved across a ratchet. A
reprice passes only the stop, the merge keeps the take profit, and the pair is
re-placed as an `oco`. `closeFraction="1"` closes the whole net leg, so a partial
reduction leaves the stop valid and core does not resize. The trigger basis
resolves to `last`, which is in the protection basis set.

The matrix reports `TRAILING` only when the profile certifies both `PROTECTION`
and `TRAILING`, which the recorded runs below satisfy.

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

Two further passes were recorded on the same demo account and instrument. The
`--protection` pass ran with a mid price of `0.05586525`, opened one market
position, exercised set, get, and clear on both sides, and closed the position.

| Check | Result |
| --- | --- |
| protection.capability | pass, supported |
| protection.flat | pass, no open leg |
| protection.open | pass, position id `4155932452496273410`, quantity 1.0 |
| protection.get_empty | pass, both sides `None` |
| protection.stop_set | pass, read back `0.0502787` |
| protection.take_profit_set | pass, read back stop `0.0502787` and take profit `0.0614518` |
| protection.mirror_clean | pass, protective orders absent from the order mirror |
| protection.clear_stop | pass, take profit preserved at `0.0614518` |
| protection.clear_take_profit | pass, both sides `None` |
| protection.close | pass, `FILLED` |
| final balances and positions | available, 4 currencies, 0 open legs |

The `--trailing` pass ran with a mid price of `0.0550495`, after the adapter
gained the price check that runs before a cancel. It attached synthetic trailing,
advanced one
synthetic tick derived from the live price, and closed the position.

| Check | Result |
| --- | --- |
| trailing.protection_capability | pass, supported |
| trailing.flat | pass, no open leg |
| trailing.open | pass, position id `4155932452496273410`, quantity 1.0 |
| trailing.attach | pass, `SYNTHETIC`, `ARMED`, stop `0.0539686`, take profit `0.0578135` |
| trailing.attach_protection | pass, both sides read back |
| trailing.ratchet | pass, stop raised to `0.0544803`, one reprice |
| trailing.ratchet_protection | pass, take profit preserved at `0.0578135` |
| trailing.mirror_clean | pass, protective orders absent from the order mirror |
| trailing.cancel | pass, phase `cancelled` |
| trailing.cancel_clear | pass, both sides `None` |
| trailing.close | pass, `FILLED` |
| final balances and positions | available, 4 currencies, 0 open legs |

## Promotion record

Promoted from `sandbox_validated` to `certified` on 2026-12-04, after the
recorded demo runs above and sign off on the documented limitations. Position
protection and synthetic trailing are certified by the recorded `--protection`
and `--trailing` runs. The profile remains demo only and net account mode only;
a live profile needs its own review and a test with real funds.
