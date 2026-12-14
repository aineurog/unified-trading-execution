# unified-trading-execution-ccxt

Development harness for the CCXT adapter that ships inside
[unified-trading-execution](https://github.com/aineurog/unified-trading-execution).

The adapter source lives in the core distribution at
`packages/core/src/unified_trading_execution/ccxt/`. This package holds the tests
and installs the pinned CCXT release. It ships no Python packages of its own.

## Status

The adapter is a breadth tier path to crypto exchanges that do not have a
dedicated adapter. It never enables an exchange because CCXT lists it: a client
can only be constructed for an exact reviewed profile in the allowlist.

The first slice is Kraken spot. It covers market, limit, stop, and stop limit
orders; client order ID round trip; instrument metadata; balances; open orders;
fills; submission recovery; ticker and candle reads; and reconciliation. The
shipped allowlist records Kraken spot as a `candidate`, so the adapter refuses
to construct a client for it by default. Kraken advertises no sandbox or demo
environment at the pinned release, so validation needs a documented live test
with minimal funds or a substitute venue.

The second entry in the shipped allowlist is OKX linear swaps in the demo
environment, in net account mode, recorded as `certified`. It replaces Kraken
spot as the venue validation substitute because Kraken offers no test
environment. Demo conformance runs passed every check, and the runs are recorded
with their evidence at `certifications/okx-swap-linear.md`.

OKX linear swaps in a net account implement position protection as owned
`conditional` and `oco` algo orders sized with `closeFraction="1"`, so a trigger
closes the whole net position. Set, get, and clear are available, an unmentioned
side keeps its price and trigger type, and only market execution on trigger with
a `last` or `mark` basis is accepted. The recorded `--protection` demo run
certifies `PROTECTION` for the OKX profile. Kraken spot and Bitget linear swaps
raise `NotImplementedError` instead of reporting a false absence. Before
cancelling, set and partial clear check every remaining trigger against a fresh
quote, so a trigger on the wrong side of the market is refused while the
position keeps its protection.

Synthetic trailing runs on that protection with no OKX specific adapter code.
Core auto routing sends a trailing request to synthetic mode because no native
position scoped trail is proven, writes the stop through the owned protection,
and preserves a static take profit through the merge. A ratchet rewrites the
stop and re-places the pair as an `oco`. Native `move_order_stop` is explicitly
unsupported. The recorded `--trailing` demo run certifies `TRAILING`, and the
matrix reports it because the profile certifies both protection and trailing.

The third entry in the shipped allowlist is Gate linear swaps on the venue
testnet, in net account mode, recorded as `sandbox_validated`. Trigger orders
route through Gate's `price_orders` endpoints, client order ids round trip
through the reversible `t-` plus base64url `text` encoding, position legs
derive their identity from the venue `open_time`, and fills backfill through
the settle scoped trades listing after a restart. Private streams certify
order and fill channels; the position and balance channels are subscribed but
publish nothing by design (position deltas carry no `open_time`, balance rows
never carry `free`/`available`), and trigger orders are covered by REST
reconcile only. The recorded testnet runs are at
`certifications/gate-swap-linear.md`. Position protection and synthetic
trailing are certified from the recorded `--protection` and `--trailing` runs.

The fourth entry in the shipped allowlist is BingX linear swaps in the demo
environment, in net account mode, recorded as `certified`. Regular and trigger
orders share one order space and the venue derives the order type; a trigger
fires into a child order that inherits the client order id and carries the
`triggerOrderId` backlink; position identity is the real venue `positionId`;
and fills join through the raw `trade/fillHistory` endpoint. Position
protection uses owned reduce only market on trigger legs bound at the position
level, and synthetic trailing ratchets the stop while preserving the take
profit. The demo margin currency is VST; position stream deltas carry no
position identity and stay REST authoritative. The recorded demo runs are at
`certifications/bingx-swap-linear.md`.

The fifth entry in the shipped allowlist is Derive linear swaps on the venue
testnet, in net account mode, recorded as `certified`. Margin is held in per
risk universe subaccounts: every private call is scoped to a `subaccount_id`,
order placement resolves the subaccount covering the instrument's risk
universe, and account wide reads fan out over every discovered subaccount.
Trigger orders are limit orders carrying a trigger price and settle in place,
so there is no market on trigger type; position identity is the derived
`subaccount_id:symbol` leg id; and fills join through the order `label`
echo. Position protection uses two owned reduce only trigger legs per
position at mark basis, and synthetic trailing ratchets the stop while
preserving the take profit. Position deltas carry no position identity and
the balance channel is subaccount scoped with totals only, so both stay REST
authoritative. The recorded testnet runs are at
`certifications/derive-swap-linear.md`.

The sixth entry in the shipped allowlist is Deribit linear swaps on the venue
testnet, in net account mode, recorded as `certified`. Regular and trigger
orders share one order space, the client order id travels in the venue `label`
as a reversible 32 hex encoding, and a resting trigger fires in place under its
own order id. Position identity is the synthesized `<symbol>:<side>` leg id,
and fills join through the venue order id map built from the label echo.
Position protection uses two owned reduce only market on trigger legs, and
synthetic trailing ratchets the stop while preserving the take profit. The
venue exposes no position stream, so positions stay REST authoritative while
orders, fills, and balance stream. The recorded testnet runs are at
`certifications/deribit-swap-linear.md`.

Private streams are implemented behind `STREAMS` evidence: a profile that
certifies them builds the client from `ccxt.pro` and supervises order, fill,
balance, and position watches with reconnect and REST gap repair. OKX linear
swaps in the demo environment, Gate linear swaps on the testnet, BingX
linear swaps in the demo environment, Derive linear swaps on the testnet, and
Deribit linear swaps on the testnet certify `STREAMS`; no other shipped profile
does, and streams never downgrade silently to polling. Derive subscribes
orders, fills, and positions on one pinned subaccount and does not subscribe
the balance channel at all; its position deltas are dropped and positions and
balances stay REST authoritative. Deribit has no position watch method, so
positions stay REST authoritative while orders, fills, and balance stream.
The conformance harnesses validate the supervisor with `--streams`.

## Installation

```bash
pip install "unified-trading-execution[ccxt]"
```

`pip install "unified-trading-execution[all]"` also installs CCXT. The extra pins
`ccxt==4.5.95`. For a source checkout:

```bash
pip install -e packages/core
pip install -e packages/adapter-ccxt
```

## Capability reporting

The capability matrix joins reviewed profile evidence with the implementation.
A feature is enabled only when both are true:

```python
from unified_trading_execution.ccxt import capability_matrix_rows

matrix = adapter.capability_matrix(instrument)
print(matrix.enabled)
print(matrix.denied)
for row in capability_matrix_rows([matrix]):
    print(row)
```

The read only probe reports what the configured account can see without
writing, placing, or cancelling anything:

```python
from unified_trading_execution.ccxt import probe_ccxt

report = await probe_ccxt(adapter, instruments=[instrument])
for row in report.as_rows():
    print(row["check"], row["status"], row["detail"])
```

## Running tests

```bash
pytest packages/adapter-ccxt/tests/
```

The suite covers profile selection, capability reporting, the venue behavior
contract, Kraken spot, OKX linear swap, Gate linear swap, BingX linear
swap, Derive linear swap, and Deribit linear swap order translation, trigger
orders, recovery,
reconciliation, market data,
rate limits, the read
only probe, private stream translation and supervision, the owned position
protection contract, synthetic trailing over that protection, and the explicit
unsupported native trailing contract. It uses deterministic fakes for the
vendor client; no live account is used.

The adapter resolves one venue behavior per profile from a static map in
`unified_trading_execution/ccxt/venues/`. The generic mechanics stay in the
adapter and the shared default; a venue module holds only its overrides. Order
request, create reply, REST open order, stream, position, and fill translation
are behavior hooks, so the adapter never selects a translator by exchange name.
The contract in `tests/contract/test_venue_behavior.py` parameterizes every
mapped behavior and fails when a declared capability is not implemented.

## Demo conformance

`conformance/okx_swap_linear_demo.py` is the operator run pass used to validate
the OKX linear swap demo profile against the demo venue. It reads credentials from
`OKX_DEMO_API_KEY`, `OKX_DEMO_API_SECRET`, and `OKX_DEMO_PASSPHRASE` for a net
position mode demo account, and never prints them.

```bash
# Read only: market resolution, balances, positions, open orders, fills
python packages/adapter-ccxt/conformance/okx_swap_linear_demo.py

# Place, read back, recover, and cancel a regular limit and a trigger order
python packages/adapter-ccxt/conformance/okx_swap_linear_demo.py --execute

# Also place a small market order and confirm a fill joins
python packages/adapter-ccxt/conformance/okx_swap_linear_demo.py --market-order

# Validate private streams for the shipped profile
python packages/adapter-ccxt/conformance/okx_swap_linear_demo.py --streams

# Exercise position TP/SL set, get, and clear on one opened position
python packages/adapter-ccxt/conformance/okx_swap_linear_demo.py --protection

# Exercise synthetic trailing over the owned protection on one opened position
python packages/adapter-ccxt/conformance/okx_swap_linear_demo.py --trailing
```

The `--streams` pass builds the client from `ccxt.pro` under the shipped
profile, then places and cancels orders and confirms that the supervisor
publishes the open, cancelled, and filled states, the fill, the position, and
the balance before the run exits. It places and cancels real demo orders.

The `--protection` pass requires a flat instrument, opens one market position,
then reads empty protection, sets a stop loss, sets a take profit while keeping
the stop, confirms the orders stay out of the order mirror, clears each side,
and reads empty again. It clears owned protection and closes the position reduce
only on the way out, even when a step fails.

The `--trailing` pass also requires a flat instrument and opens one market
position, then attaches a 2 percent synthetic trail with a static 5 percent take
profit through the real core manager. It confirms the state is synthetic and
armed, the stop and take profit are on the venue, a ratchet moves the stop while
keeping the take profit, and cancelling with clear removes the owned protection.
It clears protection and closes the position reduce only on the way out, even
when a step fails. `--streams`, `--protection`, and `--trailing` are mutually
exclusive, and `--protection` and `--trailing` imply `--execute`.

`conformance/gate_swap_linear_demo.py` is the operator run pass for the Gate
linear swap testnet profile. It reads credentials from `GATE_TESTNET_API_KEY`,
`GATE_TESTNET_API_SECRET`, and `GATE_TESTNET_API_PASSPHRASE` and never prints
them. The same mode flags apply, plus two Gate specific passes:

```bash
# Prove a fired trigger's fill joins back to the parent client id
python packages/adapter-ccxt/conformance/gate_swap_linear_demo.py --trigger-fire

# Prove a fresh adapter backfills fills after a restart with no session state
python packages/adapter-ccxt/conformance/gate_swap_linear_demo.py --restart-backfill
```

`--restart-backfill` opens a position, rests a reduce only trigger, disconnects
the adapter, reconnects a fresh one, lets the venue resolve the trigger while
down, and polls `fetch_fills` until both the regular fill and the spawned
child's fill join to their client ids. `--trigger-fire-timeout` and
`--trigger-fire-offset` tune the wait and trigger distance.

`conformance/bingx_swap_linear_demo.py` is the operator run pass for the BingX
linear swap demo profile. It reads credentials from `BINGX_TESTNET_API_KEY` and
`BINGX_TESTNET_API_SECRET` and never prints them. The same mode flags apply:

```bash
# Read only: market resolution, balances, positions, open orders, fills
python packages/adapter-ccxt/conformance/bingx_swap_linear_demo.py

# Place, read back, recover, and cancel a regular limit and a trigger order
python packages/adapter-ccxt/conformance/bingx_swap_linear_demo.py --execute

# Also place a small market order and confirm a fill joins
python packages/adapter-ccxt/conformance/bingx_swap_linear_demo.py --market-order

# Validate private streams for the shipped profile
python packages/adapter-ccxt/conformance/bingx_swap_linear_demo.py --streams

# Exercise position TP/SL set, get, and clear on one opened position
python packages/adapter-ccxt/conformance/bingx_swap_linear_demo.py --protection

# Exercise synthetic trailing over the owned protection on one opened position
python packages/adapter-ccxt/conformance/bingx_swap_linear_demo.py --trailing

# Prove a fired trigger's fill joins back to the client id
python packages/adapter-ccxt/conformance/bingx_swap_linear_demo.py --trigger-fire

# Prove a fresh adapter backfills fills after a restart with no session state
python packages/adapter-ccxt/conformance/bingx_swap_linear_demo.py --restart-backfill
```

`--trigger-fire-timeout` and `--trigger-fire-offset` tune the wait and trigger
distance for the trigger passes.

`conformance/derive_swap_linear_sandbox.py` is the operator run pass for the
Derive linear swap testnet profile. It reads credentials from
`DERIVE_TESTNET_WALLET_ADDRESS` and `DERIVE_TESTNET_PRIVATE_KEY` (an Ethereum
keypair; the order signer is derived from the key) and never prints them.
`DERIVE_TESTNET_SUBACCOUNT_ID` optionally pins one subaccount and
`DERIVE_TESTNET_SIGNER_ADDRESS` pins a session key signer. The same mode
flags apply:

```bash
# Read only: market resolution, balances, positions, open orders, fills
python packages/adapter-ccxt/conformance/derive_swap_linear_sandbox.py

# Place, read back, recover, and cancel a regular limit and a trigger order
python packages/adapter-ccxt/conformance/derive_swap_linear_sandbox.py --execute

# Also place a small market order and confirm a fill joins
python packages/adapter-ccxt/conformance/derive_swap_linear_sandbox.py --market-order

# Validate private streams for the shipped profile
python packages/adapter-ccxt/conformance/derive_swap_linear_sandbox.py --streams

# Exercise position TP/SL set, get, and clear on one opened position
python packages/adapter-ccxt/conformance/derive_swap_linear_sandbox.py --protection

# Exercise synthetic trailing over the owned protection on one opened position
python packages/adapter-ccxt/conformance/derive_swap_linear_sandbox.py --trailing

# Prove a fired trigger's fill joins back to the client id
python packages/adapter-ccxt/conformance/derive_swap_linear_sandbox.py --trigger-fire

# Prove a fresh adapter backfills fills after a restart with no session state
python packages/adapter-ccxt/conformance/derive_swap_linear_sandbox.py --restart-backfill
```

`--symbol` pins a CCXT unified symbol; picking a symbol in a different risk
universe (for example `XRP/USDC:USDC`) exercises the subaccount routing.
`--trigger-fire-timeout` and `--trigger-fire-offset` tune the trigger
passes.

`conformance/deribit_swap_linear_sandbox.py` is the operator run pass for the
Deribit linear swap testnet profile. It reads credentials from
`DERIBIT_TESTNET_API_KEY` and `DERIBIT_TESTNET_API_SECRET` and never prints
them. The same mode flags apply:

```bash
# Read only: market resolution, balances, positions, open orders, fills
python packages/adapter-ccxt/conformance/deribit_swap_linear_sandbox.py

# Place, read back, recover, and cancel a regular limit and a trigger order
python packages/adapter-ccxt/conformance/deribit_swap_linear_sandbox.py --execute

# Also place a small market order and confirm a fill joins
python packages/adapter-ccxt/conformance/deribit_swap_linear_sandbox.py --market-order

# Validate private streams for the shipped profile
python packages/adapter-ccxt/conformance/deribit_swap_linear_sandbox.py --streams

# Exercise position TP/SL set, get, and clear on one opened position
python packages/adapter-ccxt/conformance/deribit_swap_linear_sandbox.py --protection

# Exercise synthetic trailing over the owned protection on one opened position
python packages/adapter-ccxt/conformance/deribit_swap_linear_sandbox.py --trailing

# Prove a fired trigger's fill joins back to the client id
python packages/adapter-ccxt/conformance/deribit_swap_linear_sandbox.py --trigger-fire

# Prove a fresh adapter backfills fills after a restart with no session state
python packages/adapter-ccxt/conformance/deribit_swap_linear_sandbox.py --restart-backfill
```

The position channel check prints an expected `SKIP` because the venue exposes
no position stream. `--symbol` and `--quantity` pin the instrument and size,
and `--trigger-fire-timeout` and `--trigger-fire-offset` tune the trigger
passes.

Every step prints one `PASS`, `FAIL`, or `SKIP` line, and the process exits non
zero when a check fails. Resting orders are cancelled on exit. Add `--symbol`
to pin a CCXT unified symbol and `--quantity` to change the contract size. The
harness is not part of the automated suite and is never run by CI.

## Upgrade procedure

A CCXT version bump is a new certification input. Read the CCXT changelog, re-run
the unit and contract suites against the new pin, re-validate any sandbox
profile whose venue behavior changed, mark profiles stale when evidence is
invalidated, and update the pin and release notes together.

## License

Apache License 2.0. See the [LICENSE](../../LICENSE) file at the repository root.
