# Gate.io linear swaps (testnet)

## Profile

| Field | Value |
| --- | --- |
| `exchange_id` | `gate` |
| `market_type` | `swap` |
| `subtype` | `linear` |
| `environment` | `sandbox` |
| `account_modes` | `{"net"}` |
| Shipped status | `sandbox_validated` |

Gate's only non-live endpoint set is the testnet, reached with
`set_sandbox_mode(True)` against `api-testnet.gateapi.io`; the private
WebSocket is `wss://ws-testnet.gate.com`. The profile stays testnet only; a
live profile needs its own review.

## Why this profile

Gate offers a real testnet at the pinned `ccxt==4.5.95` release, so linear
swaps can be validated without live funds. The venue diverges enough from the
unified default — `price_orders` trigger routing, `text` client order ids,
`open_time` position identity, settle-scoped trade history — to warrant its
own behavior module, recorded here at `sandbox_validated`.

## Evidence

Read against the pinned `ccxt==4.5.95` source and raw WebSocket payloads,
then proven against deterministic fakes and the recorded testnet runs below:

| Area | Test module |
| --- | --- |
| Client order ID codec, request shape, status map, profile gate | `tests/unit/test_gate_adapter.py` |
| Position entries, leg identity, open/history listings, fill joins | `tests/unit/test_gate_adapter.py` |
| Settle-scoped restart backfill and listing pagination | `tests/unit/test_gate_adapter.py` |
| Stream order/position translation and dropped deltas | `tests/unit/test_gate_adapter.py` |
| Venue behavior contract cases | `tests/contract/test_venue_behavior.py` |
| Testnet conformance harness | `conformance/gate_swap_linear_demo.py` |
| Shipped allowlist entry | `tests/unit/test_profiles.py`, `tests/unit/test_catalog_default_deny.py` |

## Capabilities

Certified at `sandbox_validated`:

- `ORDER_TYPES`
- `CLIENT_ORDER_ID`
- `POSITION_IDENTITY`
- `RECONCILIATION`
- `MARKET_DATA`
- `STREAMS`

`PROTECTION` and `TRAILING` are implemented in `venues/gate.py` — owned
trigger orders on `price_orders` with derived `ute`-style client ids — and
covered by unit and contract tests, but their `--protection` and `--trailing`
conformance passes have not been recorded yet. They are deliberately absent
from the shipped capability set until those runs exist.

## Environment

Gate provides only a testnet; there is no separate demo URL and no live
profile. The adapter calls `set_sandbox_mode(True)` before loading markets
and does not apply the generic URL check. `SANDBOX` is the only non-live
environment the profile accepts; `LIVE` is not shipped.

## Account mode

The profile permits only `net` account mode. Gate reports position rows with
`mode: "single"` on the testnet account, and the derived leg identity
(`symbol:side:open_time_ms`) assumes one net leg per contract side. Dual/hedge
mode has no reviewed position identity and is rejected by the profile
constraint.

## Instruments

Gate linear contracts are USDT-settled (`DOGE_USDT`, `BTC_USDT`). Order
amounts are in contracts; CCXT surfaces `contractSize` and the adapter
converts through the instrument multiplier like every other venue.

## Orders

| Unified order type | CCXT payload | Parameters | Allowed time in force |
| --- | --- | --- | --- |
| `MARKET` | `market` | `clientOrderId` | `GTC` |
| `LIMIT` | `limit` with price | `clientOrderId` | `GTC` |
| `STOP` | trigger order on `price_orders` | `clientOrderId`, `triggerPrice` | `GTC` |
| `STOP_LIMIT` | trigger limit on `price_orders` | `clientOrderId`, `triggerPrice` | `GTC` |

`reduce_only` is forwarded for closing legs. Trigger orders (`STOP`,
`STOP_LIMIT`) route through Gate's `price_orders` endpoints with
`params.trigger=True`; the finished order surfaces in the trigger listing
space, not the regular one. A fired trigger spawns a child order in the
regular space; the child carries no client text, so fills join back to the
parent through the finished-orders listing and the venue `trade_id` chain.
Trigger orders are normalized to `GTC` on read-back because the spawned
child executes IOC at market.

## Client order IDs

Core issues a dashed UUIDv7. Gate caps the order `text` field at 28
characters and ccxt prepends `t-` itself, so the adapter sends `t-` plus the
URL-safe base64 of the UUID's 16 raw bytes — 24 characters inside the venue
charset. The encoding is reversible: a venue echo is rewritten back to the
dashed UUID so it joins the stored record after a restart. Free text is
rejected rather than truncated.

## Reconciliation

- Open orders are read from both order spaces: regular `fetch_open_orders`
  and trigger `fetch_open_orders(params={"trigger": True})`, concatenated.
- History reads closed and canceled listings in both spaces. Every paginated
  listing — open orders, closed orders, and `fetch_my_trades` — pages with
  the venue `offset`/`limit` parameters (50 per page, up to 20 pages) via
  `fetch_pages`; a listing that cannot advance raises instead of returning a
  partial page silently.
- Position entries derive the leg id from the raw `open_time` field:
  `symbol:side:open_time_ms`. `open_time` is real venue data — `0` when flat,
  the position open timestamp while open — not a fabricated value. The REST
  `id` field is a margin-tier constant shared across contracts and cannot
  identify a leg.
- Fills come from `fetch_my_trades`. A trade's own client order id wins;
  otherwise the venue order id joins through the open and finished order
  listings in both spaces. An unjoinable trade keeps a namespaced key and
  still reconciles by `platform_fill_id`.
- After a restart with no order hints, positions, or remembered symbols, the
  fill backfill falls back to a settle-scoped unfiltered
  `fetch_my_trades(None, since, …)` call, so fills are recovered from trade
  history alone. The history lookup scope derives its symbols from the
  returned trades rather than from session state.

## Recovery

A lookup uses the remembered symbol and trigger flag to query one order by
client id in the matching order space, trying open and finished listings.
Without a hint it scans both spaces' open, closed, and canceled listings.
Absence is reported only when every lookup completes; any lookup failure
raises, so an incomplete search is never reported as absence.

## Private streams

The profile certifies `STREAMS`, so the shipped configuration builds
`ccxt.pro` and supervises the private channels. `ORDER_TYPES`-level order
updates and fills stream live; the recorded `--streams` pass observed open,
cancel, and fill transitions plus `platform_fill_id` values on the testnet.

Two channels are subscribed but intentionally publish nothing, verified
against raw `futures.positions` and `futures.balances` payloads:

- **Positions** — the channel pushes deltas only (no subscribe-time
  snapshot) carrying `contract`, `size`, `entry_price`, `update_id`, `time`,
  and `user`, but no `open_time` and no position id. The WS `time` field is
  the update time, not the open time, so it cannot mint the REST leg id.
  Publishing would fabricate identity; every delta is dropped and REST
  `fetch_positions` stays authoritative.
- **Balance** — rows carry an absolute running `balance` (matching REST
  `total`) plus `change` and `type` (`fee`/`pnl`), but never `free`,
  `available`, or `used`. Margin locks produce no message at all, so
  `free` cannot be derived; publishing `total`-only would overstate
  available margin. Entries normalize to empty and REST `fetch_balance`
  stays authoritative.

Documented limitation: trigger orders live on the `futures.autoorders`
channel, which the adapter does not subscribe — `watch_orders` is called
without channel params and there is no second orders channel. A resting
trigger's lifecycle is invisible to streams and is covered by the REST
reconcile path, proven by the recorded `--trigger-fire` and
`--restart-backfill` runs. The spawned child order and its fills do stream
through the regular order and `futures.usertrades` channels. Public market
data channels are out of scope; market data is REST.

## Recorded testnet runs

Run on 2026-12-08/09 by the operator against the Gate testnet, with the
pinned `ccxt==4.5.95`, on account `gate-swap-linear-sandbox-5afdf3cb9fe0cc50`.
Instrument `BTC/USDT:USDT` (quantity 1 contract).

`--trigger-fire` — opened one market position, rested a reduce-only sell
stop below mid, and waited for the venue to fire it:

| Check | Result |
| --- | --- |
| trigger_fire.flat | pass, no open leg |
| trigger_fire.open | pass, position opened `FILLED` |
| trigger_fire.place | pass, trigger `48388.4` vs mid `48520.4` |
| trigger_fire.fired | pass, trigger resolved |
| trigger_fire.fill_join | pass, `fills=1 platform_fill_id=1664212821` joined to the parent client id |
| trigger_fire.position_flat | pass, position closed by the fired trigger |

`--restart-backfill` — opened a position, rested a trigger, disconnected the
adapter entirely, reconnected a fresh adapter with no session state, let the
venue resolve the trigger while down, and proved both fills backfill:

| Check | Result |
| --- | --- |
| restart_backfill.flat | pass, no open leg |
| restart_backfill.open | pass, position id `BTC/USDT:USDT:long:1796818472000` |
| restart_backfill.place | pass, trigger `48609.2` vs mid `48645.3` |
| restart_backfill.reconnect | pass, fresh adapter connected |
| restart_backfill.fired_flat | pass, trigger resolved while down |
| restart_backfill.open_fill | pass, regular fill joined via `t-` text with zero session state |
| restart_backfill.trigger_fill | pass, child fill joined via settle-scoped trades + finished listing, `platform_fill_id=1664597223` |

Earlier passes on the same account covered connect, instrument/ticker/candle
probes, balance/position/order/fill probes, regular limit place-lookup-cancel,
market order fill join, reduce-only close, and the `--streams` supervisor pass
(order open/cancel/fill transitions and fill ids observed live). The operator
confirmed no resting orders or positions remained after each run.

Raw WebSocket probes (`not_push/ccxt/probe_gate_position_rest_vs_ws.py`,
`probe_gate_balance_rest_vs_ws.py`) captured the verbatim `futures.positions`
and `futures.balances` payloads quoted in the Private streams section.

## Promotion record

Promoted into the shipped allowlist at `sandbox_validated` on 2026-12-09,
after the recorded testnet runs above and sign-off on the documented stream
limitations. `PROTECTION` and `TRAILING` stay uncertified until their
conformance passes are recorded; a live profile needs its own review and a
test with real funds.
