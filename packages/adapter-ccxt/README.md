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

The second reviewed profile is OKX linear swaps in the demo environment, in net
account mode, recorded as `sandbox_validated`. It replaces Kraken spot as the
venue validation substitute because Kraken offers no test environment. A demo
conformance run passed every check, and the run is recorded with its evidence at
`certifications/okx-swap-linear.md`. Promotion to `certified` still needs sign
off.

Position protection and native position scoped trailing are explicitly
unsupported. Calls raise `NotImplementedError` instead of reporting a false
absence. Synthetic trailing is unavailable because it needs position
protection.

Private streams are implemented behind `STREAMS` evidence: a profile that
certifies them builds the client from `ccxt.pro` and supervises order, fill,
balance, and position watches with reconnect and REST gap repair. No shipped
profile certifies `STREAMS` yet, so streams stay unavailable in the default
allowlist and never downgrade silently to polling. The demo conformance harness
can exercise the supervisor against a candidate profile with `--streams`; the
shipped OKX entry stays REST only until that run passes.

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

The suite covers profile selection, capability reporting, Kraken spot and OKX
linear swap order translation, trigger orders, recovery, reconciliation, market
data, rate limits, the read only probe, private stream translation and
supervision, and the explicit unsupported contract for protection and trailing.
It uses deterministic fakes for the vendor client; no live account is used.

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

# Validate private streams against a candidate profile that certifies STREAMS
python packages/adapter-ccxt/conformance/okx_swap_linear_demo.py --streams
```

The `--streams` pass builds the client from `ccxt.pro` under a local candidate
registry, then places and cancels orders and confirms that the supervisor
publishes the open, cancelled, and filled states, the fill, the position, and
the balance before the run exits. It does not change the shipped allowlist and
still places and cancels real demo orders.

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
