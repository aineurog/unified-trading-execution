# Derive linear swaps (testnet)

## Profile

| Field | Value |
| --- | --- |
| `exchange_id` | `derive` |
| `market_type` | `swap` |
| `subtype` | `linear` |
| `environment` | `sandbox` |
| `account_modes` | `{"net"}` |
| Shipped status | `certified` |

Derive.xyz provides only a testnet, reached with `set_sandbox_mode(True)`:
REST on `testnet.api.derive.xyz/v3` and private streams on the testnet
WebSocket host. There is no separate demo trading flag and no live profile.
Credentials are Ethereum keypairs: the owner wallet address plus the private
key, with the order signer derived from the key unless a session key is
pinned.

## Why this profile

Derive's v3 API diverges enough from the unified default to warrant its own
behavior module: margin is held in per risk universe subaccounts rather than
one account wallet, private reads span three order listings, trigger orders
settle in place instead of firing into a child, position rows carry no
venue identity at all, every order create is an EIP-712 style signed request
with a required fee ceiling, and both the position and balance stream
channels are unusable as unified sources. Recorded here at `certified`.

## Evidence

Read against the pinned `ccxt==4.5.95` source and raw WebSocket payloads,
then proven against deterministic fakes and the recorded testnet runs below:

| Area | Test module |
| --- | --- |
| Client order ID codec, request shape, status map, profile gate | `tests/unit/test_derive_adapter.py` |
| Subaccount and risk universe resolution, order routing | `tests/unit/test_derive_adapter.py` |
| Trigger lifecycle, in place settle, order listings | `tests/unit/test_derive_adapter.py` |
| Position identity derivation, protection legs | `tests/unit/test_derive_adapter.py` |
| Fill joins through the order label echo, restart backfill | `tests/unit/test_derive_adapter.py` |
| REST balance normalization across subaccounts | `tests/unit/test_derive_adapter.py` |
| Balance channel opt out (`supports_balance_stream`) | `tests/unit/test_derive_adapter.py` |
| Venue behavior contract cases | `tests/contract/test_venue_behavior.py` |
| Testnet conformance harness | `conformance/derive_swap_linear_sandbox.py` |
| Shipped allowlist entry | `tests/unit/test_profiles.py`, `tests/unit/test_catalog_default_deny.py` |

The raw venue contract is consolidated in `not_push/ccxt/DERIVE_FINDINGS.md`
with the `not_push/ccxt/derive/probe_*.py` probes that captured it,
including `probe_subaccounts.py` and `probe_balance_streams.py` for the
subaccount scope proofs.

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

Order types are `MARKET`, `LIMIT`, and `STOP_LIMIT` only: Derive trigger
orders are always limit orders carrying a trigger price, and there is no
market on trigger type, so unified `STOP` is not declared. Position
protection uses two owned reduce only trigger legs per position at mark
basis, and synthetic trailing runs in core over that protection; both were
exercised end to end by the recorded `--protection` and `--trailing`
runs.

## Environment

`set_sandbox_mode(True)` routes REST to `testnet.api.derive.xyz/v3` and WS
to the testnet socket for both the `SANDBOX` and `DEMO` profile
environments; the shipped profile is `sandbox`. The adapter rejects `LIVE`
and never falls back to it.

## Account mode

The profile permits only `net` account mode. Derive has no hedge flag;
margin isolation is expressed through subaccounts instead. Each subaccount
belongs to exactly one risk universe and holds at most one signed position
per instrument, so `(subaccount, instrument)` is a complete position
identity. Observed on the testnet wallet: subaccounts 88804 (risk universe
0, empty), 88805 (RU1), 88806 (RU3), and 88816 (RU4); risk universe 2 lists
swaps but has no subaccount, and orders there fail fast locally.

## Instruments

Derive linear contracts are USDC margined perpetual swaps. Every private
call is scoped to a `subaccount_id`; the behavior resolves the subaccount
covering the instrument's risk universe before order placement and rejects
an instrument whose risk universe no subaccount covers. Account wide reads
(positions, orders, history, trades, balances) fan out over every
discovered subaccount and sum the rows. `options['subaccount_id']` pins a
single subaccount for deployments that want one margin pool.

## Orders

| Unified order type | Venue order type | Parameters | Allowed time in force |
| --- | --- | --- | --- |
| `MARKET` | market order | `subaccount_id`, `max_fee`, `signature_expiry_sec`, signed `limit_price` worst bound | `GTC` |
| `LIMIT` | limit order | `subaccount_id`, `max_fee`, `signature_expiry_sec` | `GTC` |
| `STOP_LIMIT` | trigger limit order | `subaccount_id`, `max_fee`, `signature_expiry_sec`, `triggerPrice`, `price` | `GTC` |

Only `GTC` is declared for every type: `ioc`, `fok`, and `post_only` were
never probed on the wire and stay undeclared.

Every create is signed: `max_fee` is a required USDC ceiling (default 100,
the venue rejects a fee below its computed floor), `signature_expiry_sec`
is pinned roughly 46 days out because ccxt's default sits exactly on the
venue's 90 day upper bound and flakes when the venue clock lags, and market
orders sign `limit_price` as a worst price bound derived from the mark
widened by a fixed margin. `reduce_only` is forwarded for closing legs.

## Client order IDs

Core issues a dashed UUIDv7. Derive echoes the order `label` verbatim on
orders, trades, history, and streams, capped well under 36 characters, so
the adapter sends the 32 lowercase hex characters of the UUID — reversible
so a venue echo joins the stored record after a restart. Free text is
rejected rather than truncated. Protection legs carry deterministic
`ute<hash>` labels derived from the position id.

## Trigger lifecycle

Derive has no parent to child trigger model: a resting trigger is a limit
order carrying a trigger price in the `get_trigger_orders` listing, and it
settles in place — the fill's `order_id` is the trigger's own id. There is
no market on trigger type, so `STOP` is undeclared. `get_order` answers
only for open regular orders and 404s on triggers and terminal orders, so
every lookup scans the three listings: open regular orders, resting
trigger orders, and order history.

## Reconciliation

- Open orders combine the regular and trigger listings across every
  subaccount.
- History reads `get_order_history`; a terminal transition lags the
  listings by tens of seconds, so immediate cancel and fill read backs
  retry until the history listing catches up.
- Position rows carry no venue position id and no open timestamp, so the
  behavior synthesizes `subaccount_id:symbol` — sound because one way mode
  allows exactly one signed position per instrument per subaccount, and a
  direction flip keeps the id so owned protection legs stay attached.
- Fills join through the order `label` echo across subaccounts.
- After a restart with no session state, the fill backfill reads order
  history and trades over the lookback window; the recorded
  `--restart-backfill` run proves both the regular and the fired trigger
  fills join to their client ids.

## Recovery

A lookup scans the open regular, resting trigger, and order history
listings for the remembered symbol and trigger flag. Absence is reported
only when every listing completes; any lookup failure raises, so an
incomplete search is never reported as absence. A cancel read back retries
while the history listing catches up.

## Private streams

The profile certifies `STREAMS`, so the shipped configuration builds
`ccxt.pro` and supervises the private channels. `prepare_streams` pins
`options['subaccount_id']` to the funded subaccount because the private
channels are `<subaccount_id>.orders`/`.trades`/`.positions` — one
subaccount each and the watch calls carry no params. Stream coverage is
therefore one subaccount; REST reads still cover the whole wallet.

Channel limits, verified against raw payloads:

- **Positions** — the channel pushes balance deltas only (`new_balance`/
  `previous_balance`, no position id, no prices, no subscribe snapshot), so
  every delta is dropped and REST `fetch_positions` stays authoritative.
- **Balances** — not subscribed at all. `supports_balance_stream` returns
  `False`: the `<subaccount>.balances` topic covers one subaccount while
  the unified account spans many (a live probe showed pushes of ~7970 while
  the REST aggregate was ~9967), and a row carries totals only with no
  margin in use, so `free`/`used` can never be populated. REST
  `fetch_balance` is the only balance source; the conformance harness
  asserts no balance events arrive.
- **Orders and trades** — carry real lifecycle and fill updates on the
  pinned subaccount.

## Recorded testnet runs

Run by the operator against the Derive testnet at the pinned
`ccxt==4.5.95`, through `conformance/derive_swap_linear_sandbox.py`.

Read only and `--execute --market-order` — connect, instrument resolution,
ticker/candle/balance/position/order/fill probes, regular limit and trigger
place, lookup, open listing, submission recovery, and cancel with read
back, market order fill join, and reduce only close: all checks passed on
NVDA and XRP linear swaps.

`--streams` — the supervisor published order open/cancel/fill transitions,
fill ids, and the fired trigger lifecycle live; position deltas were
skipped by design and the balance channel was confirmed unsubscribed.

`--protection` — opened one market position and exercised the protection
contract end to end: read empty, set owned reduce only trigger legs,
confirm they stay out of the order mirror, preserve the unmentioned side,
clear each side, and read empty again.

`--trailing` — opened one market position, attached a synthetic trail
through the real core manager, and ratcheted the stop while preserving
the take profit.

`--trigger-fire` — rested a trigger, waited for the venue to settle it in
place, and joined the fill back to the client id through the order label.

`--restart-backfill` — opened a position, rested a trigger, disconnected
the adapter entirely, reconnected a fresh adapter with no session state,
let the venue resolve the trigger while down, and proved both the regular
fill and the fired trigger fill backfill.

A multi risk universe run on XRP (`--execute --market-order`) proved the
subaccount routing fix: the order resolved to the risk universe 3
subaccount instead of failing on the pinned primary.

Every run finished flat with no positions and no owned protection legs.

## Promotion record

Promoted into the shipped allowlist at `certified` on 2026-12-12, after
the recorded testnet runs above covered every harness pass including the
multi risk universe order route. A live profile needs its own review and
a test with real funds; hedge style exposure across subaccounts is a
portfolio concern the profile does not model.
