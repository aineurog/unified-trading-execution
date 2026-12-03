# OKX linear swaps (demo, net account mode)

## Profile

| Field | Value |
| --- | --- |
| `exchange_id` | `okx` |
| `market_type` | `swap` |
| `subtype` | `linear` |
| `environment` | `demo` |
| `account_modes` | `{"net"}` |
| Shipped status | `mock_tested` |

The shipped allowlist entry is `MOCK_TESTED`. It is usable today, so a client
can be constructed for the demo environment. It is not yet `SANDBOX_VALIDATED`
or `CERTIFIED`; those need a recorded run against the OKX demo venue.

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

Not certified:

- `PROTECTION`: attached take profit and stop loss are separate algo orders and
  are not modeled.
- `TRAILING`: no position scoped trailing evidence.
- `STREAMS`: private websockets are not validated against the venue, so the
  client stays on `ccxt.async_support`.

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

## Remaining promotion steps

To move this profile past `mock_tested`:

1. Provide OKX demo API credentials (key, secret, passphrase) for a net mode
   account through `OKX_DEMO_API_KEY`, `OKX_DEMO_API_SECRET`, and
   `OKX_DEMO_PASSPHRASE`.
2. Run the read only pass first:
   `python packages/adapter-ccxt/conformance/okx_swap_linear_demo.py`. It
   reports market resolution, balances, positions, open orders, fills, and
   client order ID evidence without writing.
3. Run the order pass:
   `python packages/adapter-ccxt/conformance/okx_swap_linear_demo.py --execute`.
   It places and cancels a regular limit order and a trigger order, reads each
   back by client id, checks the open listing and recovery, and confirms the
   cancelled state.
4. Add `--market-order` to place a small market order and confirm a fill joins
   through the venue order id. A fired trigger fill needs market movement, so the
   `linkedAlgoOrd` join stays a separate step when one occurs.
5. Record the run, including the CCXT version, the result of each check, and any
   venue message. Promote to `sandbox_validated` only if every check passes.
6. Promote to `certified` after sign off, and keep the record with the release.

No demo credentials were used to reach `mock_tested`. The current evidence is
the CCXT 4.5.95 source review plus the deterministic tests listed above.
