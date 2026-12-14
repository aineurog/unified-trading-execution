# CCXT (breadth tier)

CCXT is a JavaScript and Python library that speaks a unified API to hundreds of
crypto exchanges. The CCXT adapter in Unified Trading Execution uses that breadth
to reach venues that do not have a dedicated adapter, without asking you to learn
a second order API.

Breadth has a cost: CCXT exposes a shared surface, but every venue has its own
order semantics, account model, and failure modes. The adapter therefore never
enables an exchange because CCXT lists it. A client can only be constructed for
an exact reviewed profile, and the profile must be usable.

!!! warning "Status: experimental"
    The first slice, Kraken spot, implements order placement, order lookup,
    cancellation, modification, instrument metadata, balances, market data, and
    reconciliation. The shipped allowlist still records it as a `candidate`, so
    the adapter refuses to construct a client for it by default. Promotion in
    the shipped allowlist waits for venue validation.

    The second entry in the shipped allowlist is OKX linear swaps in the demo
    environment, recorded as `certified` after the recorded demo conformance
    runs for streams, position protection, and synthetic trailing. It is usable
    only against the OKX demo environment and only in net account mode. Do not
    point this adapter at live funds.

    The third entry in the shipped allowlist is Gate linear swaps on the venue
    testnet, recorded as `sandbox_validated` after the recorded testnet
    conformance runs. It is usable only against the Gate testnet and only in
    net account mode. Position and balance streams are subscribed but publish
    nothing by design, and trigger orders are covered by REST reconcile rather
    than streams; see the certification record for the full evidence.

    The fourth entry in the shipped allowlist is BingX linear swaps in the
    demo environment, recorded as `certified` after the recorded demo
    conformance runs. It is usable only against the BingX demo environment,
    only in net account mode, and settles in VST. Position stream deltas carry
    no position identity and stay REST authoritative; see the certification
    record for the full evidence.

    The fifth entry in the shipped allowlist is Derive linear swaps on the
    venue testnet, recorded as `certified` after the recorded testnet
    conformance runs. It is usable only against the Derive testnet and only
    in net account mode. Margin is held in per risk universe subaccounts,
    and position and balance streams stay REST authoritative; see the
    certification record for the full evidence.

    The sixth entry in the shipped allowlist is Deribit linear swaps on the
    venue testnet, recorded as `certified` after the recorded testnet
    conformance runs. It is usable only against the Deribit testnet and only
    in net account mode. Regular and trigger orders share one order space and
    there is no position stream, so positions stay REST authoritative; see the
    certification record for the full evidence.

## Installation

The adapter ships inside the core distribution. Install the `ccxt` extra to get
the pinned vendor library:

```bash
pip install "unified-trading-execution[ccxt]"
```

`pip install "unified-trading-execution[all]"` also installs CCXT. A plain core
install imports `unified_trading_execution.ccxt` without loading the vendor SDK;
the SDK is imported lazily on the first connection.

The extra pins an exact CCXT release. The current pin is `ccxt==4.5.95`. Every
version bump requires re-certification; see [Upgrades and
re-certification](#upgrades-and-re-certification).

## How a profile is selected

Every constructible client matches a profile in an allowlist exactly, by
exchange, market type, subtype, and environment:

```python
from unified_trading_execution.ccxt import CcxtMarketType, ExchangeProfileKey

key = ExchangeProfileKey("kraken", CcxtMarketType.SPOT)
```

| Field | Meaning |
| --- | --- |
| `exchange_id` | CCXT exchange id, for example `kraken` or `coinbase` |
| `market_type` | `spot`, `swap`, `future`, or `option` |
| `subtype` | Product family inside a market type, such as `linear` or `inverse`; `None` for plain spot |
| `environment` | `live`, `sandbox`, or `demo` |

A profile carries an evidence status and a feature level capability set:

| Status | Usable | Meaning |
| --- | --- | --- |
| `candidate` | No | Not yet reviewed |
| `docs_reviewed` | Yes | Venue documentation reviewed against the adapter contract |
| `mock_tested` | Yes | Behavior proven against deterministic mocks |
| `sandbox_validated` | Yes | Behavior proven in a venue test environment |
| `certified` | Yes | Behavior proven and signed off for release |
| `suspended` | No | Withdrawn after a defect or venue change |
| `stale` | No | Evidence no longer trusted, for example after an API change |

The features are `order_types`, `client_order_id`, `position_identity`,
`reconciliation`, `market_data`, `protection`, `trailing`, and `streams`.
Certification is per feature: a profile can certify orders and market data while
leaving protection or streams unsupported.

The shipped allowlist contains six entries:

| Profile | Status | Usable |
| --- | --- | --- |
| Kraken spot, live | `candidate` | No |
| OKX linear swaps, demo, net account mode | `certified` | Yes |
| Gate linear swaps, sandbox (testnet), net account mode | `sandbox_validated` | Yes |
| BingX linear swaps, demo, net account mode | `certified` | Yes |
| Derive linear swaps, sandbox (testnet), net account mode | `certified` | Yes |
| Deribit linear swaps, sandbox (testnet), net account mode | `certified` | Yes |

Because a `candidate` profile is denied, this raises:

```python
from unified_trading_execution.ccxt import CcxtAdapter, CcxtConfig

CcxtAdapter(CcxtConfig("kraken"))
# UnsupportedProfileError: Exchange profile is candidate and cannot be used
```

The OKX demo profile resolves, but only for its exact tuple and net account
mode:

```python
from unified_trading_execution.ccxt import (
    CcxtAdapter,
    CcxtConfig,
    CcxtEnvironment,
    CcxtMarketType,
)

adapter = CcxtAdapter(
    CcxtConfig(
        "okx",
        market_type=CcxtMarketType.SWAP,
        subtype="linear",
        environment=CcxtEnvironment.DEMO,
        account_mode="net",
    )
)
```

Any other OKX environment, subtype, or account mode is denied. The evidence
record for this profile lives at
`packages/adapter-ccxt/certifications/okx-swap-linear.md`.

This default deny is deliberate. It guarantees that no credentialed client is
built for an unreviewed tuple.

### Supplying your own registry

Contributors and teams qualifying a profile can pass an explicit registry built
from their own evidence. Build it only for the exact tuple you reviewed:

```python
from unified_trading_execution.ccxt import (
    CcxtAdapter,
    CcxtConfig,
    CcxtMarketType,
    CcxtProfileRegistry,
    CertificationStatus,
    ExchangeProfileKey,
    ProfileCapability,
    ProfileCertification,
)

key = ExchangeProfileKey("kraken", CcxtMarketType.SPOT)
registry = CcxtProfileRegistry(
    (
        ProfileCertification(
            key=key,
            status=CertificationStatus.MOCK_TESTED,
            capabilities=frozenset(
                {
                    ProfileCapability.ORDER_TYPES,
                    ProfileCapability.CLIENT_ORDER_ID,
                    ProfileCapability.MARKET_DATA,
                    ProfileCapability.RECONCILIATION,
                }
            ),
        ),
    )
)
adapter = CcxtAdapter(CcxtConfig("kraken"), profile_registry=registry)
```

!!! warning
    A self supplied registry bypasses the shipped allowlist. It is a tool for
    qualification, not a claim of certification, and it does not make an
    unsupported feature supported. Do not promote a profile in the shipped
    registry without the review evidence the certification process requires.

The registry rejects duplicate keys, the exchange families `oanda` and
`polymarket`, and tuples already served by a first party adapter (Binance spot
and swaps, Bybit linear and inverse swaps, Hyperliquid swaps). Use the native
adapters for those.

## Venue behavior modules

One `CcxtAdapter` serves every profile, but venues diverge in order routing,
client order id shape, position identity, protection, and stream translation.
Each profile resolves exactly one `VenueBehavior` when the adapter is built.
The adapter keeps the generic mechanics and delegates only the divergent
points, so a venue module holds its overrides and nothing else.

Bindings live in one static map in
`unified_trading_execution/ccxt/venues/__init__.py`. The reviewed profiles
bind Kraken spot to `KrakenSpotBehavior`, OKX linear swap to
`OkxLinearSwapBehavior`, Bitget linear swap to `BitgetLinearSwapBehavior`,
Gate linear swap to `GateLinearSwapBehavior`, BingX linear swap to
`BingXLinearSwapBehavior`, Derive linear swap to
`DeriveLinearSwapBehavior`, and Deribit linear swap to
`DeribitLinearSwapBehavior`.
A profile with no entry keeps the unified default in `venues/base.py`, which is
the generic path every venue starts from.

Resolution matches the exchange, market type, and subtype, and deliberately
ignores the environment. A demo or sandbox variant of a reviewed venue reuses
its behavior instead of silently falling back to the generic path. A held out
venue keeps a behavior module and a test registry, but stays out of the shipped
allowlist until its certification record exists; the default registry denies
it.

Order translation is a hook too. The behavior builds the venue request
(`build_order_request`), parses the create reply (`parse_order_result`), and
translates REST open orders, streamed orders, streamed positions, and fills
(`translate_open_entry`, `translate_stream_order`, `translate_stream_position`,
`resolve_fill_client_order_id`). The adapter never passes an exchange name to a
translator; the behavior supplies its own identity. The default delegates to
the shared pure helpers in `ccxt/orders.py`, `ccxt/reconciliation.py`, and
`ccxt/streams.py`, which hold no adapter state and stay independently testable.
A venue with a request shape or raw status field the shared helpers do not
cover overrides the matching hook instead of editing those helpers.

Adding a venue is additive:

1. Add the certification record, or hold the profile out of the shipped
   registry.
2. Add `ccxt/venues/<exchange>.py` with the profile keys and only the methods
   that differ from the default.
3. Add one entry to the static map.
4. Add a case to `tests/contract/test_venue_behavior.py`. The suite fails when
   a behavior declares a capability the implementation does not honor, and it
   requires set, get, clear, side preservation, and flat leg handling for every
   behavior that declares position protection.

Do not add an exchange name or an `_is_<exchange>` predicate to `adapter.py` or
to the generic default in `venues/base.py`. A new venue's semantics belong in
its behavior module. The shared translation helpers keep their identity keyed
branches only for the profiles they already cover; extend them only when a
reviewed venue needs the shared shape, otherwise override the hook.

## Configuration

All settings go through an immutable `CcxtConfig`:

```python
from unified_trading_execution.ccxt import CcxtConfig, CcxtMarketType

config = CcxtConfig(
    exchange_id="kraken",
    market_type=CcxtMarketType.SPOT,
    api_key="...",
    api_secret="...",
    account_id="kraken-spot-main",
)
```

| Field | Type | Default | Notes |
| --- | --- | --- | --- |
| `exchange_id` | `str` | required | CCXT exchange id |
| `market_type` | `CcxtMarketType` | `spot` | Market family the profile serves |
| `subtype` | `str \| None` | `None` | Product family, such as `linear` |
| `environment` | `CcxtEnvironment` | `live` | `live`, `sandbox`, or `demo` |
| `api_key` | `str` | `""` | Optional; public reads work without keys |
| `api_secret` | `str` | `""` | Must be supplied together with `api_key` |
| `password` | `str` | `""` | Only for venues that need a key passphrase |
| `account_mode` | `str \| None` | `None` | Profile constraint when the venue has account modes |
| `region` | `str \| None` | `None` | Profile constraint when the venue is region scoped |
| `account_id` | `str \| None` | `None` | Stable store label; a derived value is used when omitted |
| `enable_rate_limit` | `bool` | `True` | Ask CCXT to pace requests |
| `timeout_ms` | `float` | `30000` | Request timeout; must be positive |
| `options` | `Mapping[str, object]` | `{}` | Passed to CCXT; `defaultType` and `defaultSubType` are rejected |

Supplying one half of a key pair, or a password without keys, raises
`ValueError` at construction. Set the market family with `market_type` and
`subtype`; do not smuggle `defaultType` through `options`.

Credentials are excluded from `repr`, never logged, and never returned. When
`account_id` is omitted, the derived label names the venue, market type,
subtype, environment, and either a short SHA-256 fingerprint of the API key or
`public`. The key itself is not used as a label.

## Connecting to the engine

There is no CCXT convenience engine. Use the raw adapter with the core
`Engine`, or `SyncEngine` for blocking code:

```python
import unified_trading_execution as ute
from unified_trading_execution.ccxt import CcxtAdapter, CcxtConfig

engine = ute.Engine(
    adapter=CcxtAdapter(CcxtConfig("kraken", api_key="...", api_secret="...")),
    state_store=ute.SQLiteStateStore("./ute_data/kraken_spot.db"),
)
await engine.connect()
```

The engine resolves the account label and binds the state store to platform
`ccxt` plus that account. Reusing one store for a different profile or account
raises `StateStoreOwnershipError`, so give each profile its own store.

`connect()` constructs the client, selects the environment before any
authenticated request, and loads markets. A failure after construction closes
the client and raises `PlatformConnectionError`; no client is retained.
`disconnect()` closes the client and is safe to call twice. Both operations are
serialized by an internal lock.

### Environments

`live` reaches real funds. `sandbox` and `demo` switch to a venue provided test
environment, but not every venue offers one. The adapter checks the client's
advertised URLs and raises `PlatformConnectionError` when the requested
environment is unavailable. It never falls back to live.

At the pinned release Kraken advertises no sandbox or demo environment, so a
Kraken profile cannot be validated through one. Certification for such a venue
needs either a documented live test with minimal funds or a substitute venue
that does provide a test environment.

OKX advertises its demo environment through a simulated trading header rather
than a separate URL. The adapter calls `set_sandbox_mode` for the demo profile
and does not apply the generic URL check. OKX provides only a demo environment,
so a `sandbox` profile for OKX is rejected.

Gate provides only a testnet, reached through `set_sandbox_mode` against
`api-testnet.gateapi.io` with private streams on `wss://ws-testnet.gate.com`.
A `sandbox` profile is the only Gate profile that is not live; `live` is not
shipped and would need its own review.

BingX provides only a demo environment, reached through `set_sandbox_mode`
against `open-api-vst.bingx.com` with private streams on the demo WebSocket
host. The demo account margin currency is VST rather than USDT. A `demo`
profile is the only BingX profile that is not live; `live` is not shipped and
would need its own review.

Derive provides only a testnet, reached through `set_sandbox_mode` against
`testnet.api.derive.xyz/v3` with private streams on the testnet WebSocket
host. There is no separate demo trading flag, so a `sandbox` profile is the
only Derive profile that is not live; `live` is not shipped and would need
its own review. Margin is held in per risk universe subaccounts: every
private call is scoped to a `subaccount_id`, order placement resolves the
subaccount covering the instrument's risk universe, and account wide reads
fan out over every discovered subaccount.

Deribit provides only a testnet, reached through `set_sandbox_mode(True)`
against `test.deribit.com` for REST and the testnet WebSocket host for private
streams. There is no separate demo trading flag, so a `sandbox` profile is the
only Deribit profile that is not live; `live` is not shipped and would need
its own review.

## Capability matrix

The capability matrix is the runtime source of truth for what a profile can
serve. It joins two facts: what the profile has evidence for, and what the
adapter implementation exposes for the instrument. A feature is enabled only
when both are true. Nothing is inferred from CCXT `has` flags at call time.

```python
from unified_trading_execution.types.enums import AssetClass
from unified_trading_execution.types.instrument import Instrument
from unified_trading_execution.ccxt import (
    ProfileCapability,
    capability_matrix_rows,
)

# adapter: an existing CcxtAdapter instance
btc = Instrument(
    symbol="BTC",
    quote_currency="USD",
    asset_class=AssetClass.SPOT,
    platform_symbol="BTC/USD",
)

matrix = adapter.capability_matrix(btc)
matrix.enabled                 # every capability served right now
matrix.denied                  # every capability not served
matrix.supports(ProfileCapability.ORDER_TYPES)
matrix.certifies(ProfileCapability.PROTECTION)

for row in capability_matrix_rows([matrix]):
    print(row)
```

A denied or stale profile enables nothing even when its evidence set is
populated. The same rows feed documentation tables, so the documented answer and
the runtime answer cannot drift apart.

### First slice capability answer

| Capability | Kraken spot today |
| --- | --- |
| Order types | `MARKET`, `LIMIT`, `STOP`, `STOP_LIMIT` |
| Client order ID | Round trips through `cl_ord_id` |
| Position identity | Not applicable: spot has no position legs |
| Reconciliation | Balances, open orders, and fills |
| Market data | Ticker and candles |
| Position protection | Explicitly unsupported |
| Native trailing | Explicitly unsupported |
| Synthetic trailing | Unavailable: it needs position protection |
| Private streams | Not certified for this profile |

### OKX linear swap demo capability answer

| Capability | OKX linear swaps today |
| --- | --- |
| Order types | `MARKET`, `LIMIT`, `STOP`, `STOP_LIMIT` |
| Client order ID | Round trips through `clOrdId` and `algoClOrdId` |
| Position identity | One entry per venue leg, net mode only |
| Reconciliation | Balances, open orders, fills, and trigger joins |
| Market data | Ticker with mark, and candles |
| Position protection | Certified: owned `conditional` and `oco` algo orders, net mode only |
| Native trailing | Explicitly unsupported |
| Synthetic trailing | Certified through the owned protection |
| Private streams | Certified; reported only while the supervisor runs |

OKX linear swaps in a net account implement position protection with owned
algorithm orders: `conditional` for one side and `oco` for both, sized with
`closeFraction="1"` so a trigger closes the whole net position. Set, get, and
clear are available, an unmentioned side keeps its price and trigger type, and
only market execution on trigger is accepted. Every remaining trigger is checked
against a fresh quote before the current protection is cancelled, so a stop on
the wrong side of the market is refused while the position keeps its orders
instead of being left unprotected. The trigger basis may be `last` or `mark`.
The recorded `--protection` demo run certifies `PROTECTION` for the OKX
profile.

Synthetic trailing runs on top of that protection with no OKX specific adapter
code. Core auto routing sends a trailing request to synthetic mode because the
profile has no native position scoped trail, writes the stop through the owned
protection, and keeps a static take profit through the merge. A ratchet rewrites
the stop and re-places the pair as an `oco`, so the take profit is preserved.
Because `closeFraction="1"` closes the whole net leg, a partial reduction leaves
the stop valid without resizing. Native `move_order_stop` stays unsupported
because its lifecycle is not proven. The recorded `--trailing` demo run
certifies `TRAILING`, and the matrix reports it because the profile now certifies
both protection and trailing.

### Gate linear swap testnet capability answer

| Capability | Gate linear swaps today |
| --- | --- |
| Order types | `MARKET`, `LIMIT`, `STOP`, `STOP_LIMIT` |
| Client order ID | Round trips through `text` as `t-` plus base64url of the UUID bytes |
| Position identity | One entry per venue leg from `open_time`, net mode only |
| Reconciliation | Balances, open orders in both order spaces, fills, trigger joins, restart backfill |
| Market data | Ticker and candles |
| Position protection | Certified: the recorded `--protection` run exercised set, read back, side preservation, and clear |
| Native trailing | Explicitly unsupported |
| Synthetic trailing | Certified: the recorded `--trailing` run ratcheted the stop and preserved the take profit |
| Private streams | Certified for orders and fills; positions and balance subscribed but publish nothing by design |

Gate trigger orders (`STOP`, `STOP_LIMIT`) live in a separate `price_orders`
space. Open and history listings read both spaces. A fired trigger spawns a
child order in the regular space, and the child trade carries
`text='ao-<parent id>'`; the fill joins through the known order maps, or through
a direct `fetch_order` read of the finished price order when the parent is not
known. A finished listing that exposes `info.trade_id` serves as the last
fallback. After a restart with no session state, the fill backfill falls back to
the settle scoped trades listing, proven by the recorded `--restart-backfill`
testnet run.

### BingX linear swap demo capability answer

| Capability | BingX linear swaps today |
| --- | --- |
| Order types | `MARKET`, `LIMIT`, `STOP`, `STOP_LIMIT` |
| Client order ID | Round trips through `clientOrderId` as a reversible 32-hex encoding |
| Position identity | The real venue `positionId`, net mode only |
| Reconciliation | Balances, open orders, `fullOrder` history, `trade/fillHistory` fills, trigger joins, restart backfill |
| Market data | Ticker and candles |
| Position protection | Certified: owned reduce only market on trigger legs bound at the position level, `last` or `mark` basis |
| Native trailing | Explicitly unsupported: the venue has no trailing surface |
| Synthetic trailing | Certified through the owned protection |
| Private streams | Certified for orders, fills, and balance; positions are deltas only and stay REST authoritative |

BingX keeps regular and trigger orders in a single order space and derives the
venue order type from the request fields. A trigger fires into a child order
that inherits the client order id and carries a `triggerOrderId` backlink to
the parent; `fetch_order` on the parent resolves to the child, and the order
stream reports the child `FILLED` before the parent `TRIGGERED`. Fills join
through the raw `trade/fillHistory` endpoint, which carries `tradeId`,
`clientOrderID`, and `orderId`; the unified `fetch_my_trades` lacks both the
client id and the trade id. The demo margin currency is VST, and the venue
balance normalization strips the `USDT` alias the stream rows carry.

### Derive linear swap testnet capability answer

| Capability | Derive linear swaps today |
| --- | --- |
| Order types | `MARKET`, `LIMIT`, `STOP_LIMIT` — no market on trigger type, so `STOP` is undeclared |
| Client order ID | Round trips through the order `label` as a reversible 32-hex encoding |
| Position identity | Derived `subaccount_id:symbol` leg id, net mode only |
| Reconciliation | Balances, open orders across regular and trigger listings, order history, fills, trigger joins, restart backfill |
| Market data | Ticker and candles |
| Position protection | Certified: two owned reduce only trigger legs per position at mark basis |
| Native trailing | Explicitly unsupported |
| Synthetic trailing | Certified through the owned protection |
| Private streams | Certified for orders and fills on the pinned subaccount; positions and balances stay REST authoritative |

Derive holds margin in per risk universe subaccounts: every private call is
scoped to a `subaccount_id`, order placement resolves the subaccount
covering the instrument's risk universe, and account wide reads fan out over
every discovered subaccount. Position rows carry no venue identity, so the
leg id derives from `subaccount_id:symbol` — sound because one way mode
allows one signed position per instrument per subaccount. A trigger settles
in place: the fill's `order_id` is the trigger's own id, there is no parent
child pair, and lookups scan the open regular, resting trigger, and order
history listings because `get_order` answers only for open regular orders.
Every create is signed with a required `max_fee` ceiling and a pinned
`signature_expiry_sec`.

### Deribit linear swap testnet capability answer

| Capability | Deribit linear swaps today |
| --- | --- |
| Order types | `MARKET`, `LIMIT`, `STOP`, `STOP_LIMIT` |
| Client order ID | Round trips through the venue `label` as a reversible 32 hex encoding |
| Position identity | Synthesized `<symbol>:<side>` leg id, net mode only |
| Reconciliation | Balances, open orders per settle currency, order history, fills, trigger history, restart backfill |
| Market data | Ticker with mark, and candles |
| Position protection | Certified: two owned reduce only market on trigger legs, `last` or `mark` basis |
| Native trailing | Explicitly unsupported: the venue has no certified trailing surface |
| Synthetic trailing | Certified through the owned protection |
| Private streams | Certified for orders, fills, and balance; there is no position channel, so positions stay REST authoritative |

Deribit regular and trigger orders share one order space. A resting trigger
reports `untriggered`, fires in place under the same order id with its label
retained, and maps `triggered` to `OPEN` until it reaches a terminal state.
Fill rows carry no label, so fills join through the venue order id map built
from open orders and order history. A cancelled untriggered trigger is absent
from the order state and history listings and resolves through the trigger
order history, matched on `trigger_order_id`.

Profiles without a proven set, get, and clear behavior — Kraken spot and Bitget
linear swaps — raise `NotImplementedError` instead of reporting a false
absence. Gate linear swaps implement the protection lifecycle as owned trigger
orders and certify `PROTECTION` and `TRAILING` from the recorded testnet runs:
set, read back, side preservation, clear, and a trailing ratchet that preserves
the take profit. BingX linear swaps certify the same contract from the
recorded demo runs with owned reduce only market on trigger legs bound at the
position level. Derive linear swaps certify it from the recorded testnet runs
with two owned reduce only trigger legs per position at mark basis. Deribit
linear swaps certify it from the recorded testnet runs with two owned reduce
only market on trigger legs at last or mark basis. Native
position scoped trailing is unsupported for every reviewed profile; synthetic
trailing is reported when the profile certifies protection and trailing and
the protection can set a stop while preserving the unmentioned side.
On spot, `fetch_positions()` returns an empty list without a venue call, because
spot holdings carry no entry price or position lifetime and reconcile as
balances.

## Read only probe

The probe answers "what can this account see right now?" using only read
endpoints. It never places, modifies, or cancels an order, and it never writes to
the state store.

```python
from unified_trading_execution.ccxt import probe_ccxt

report = await probe_ccxt(adapter, instruments=[btc])
for row in report.as_rows():
    print(row["check"], row["status"], row["detail"])
```

Each check reports one of four statuses:

| Status | Meaning |
| --- | --- |
| `available` | The read returned evidence |
| `unavailable` | The read ran but returned no usable evidence |
| `not_applicable` | The check does not apply to this market family |
| `not_tested` | No safe read exists, so no claim is made |

The probe reports `client_order_id` as available only when a readable record
already echoes a client order ID. It never places an order to manufacture that
evidence. Errors are reported by exception type with a truncated venue message;
the message is collapsed to one line and capped at 200 characters because venue
messages can echo request parameters. Output is deterministic against the same
inputs.

The adapter must be connected before you call the probe; otherwise it raises
`UteError`.

## Orders

Orders go through the engine's risk chain; do not call `adapter.place_order`
directly.

### Kraken spot order types and time in force

| Unified order type | CCXT payload | Allowed time in force |
| --- | --- | --- |
| `MARKET` | `market` | `GTC` |
| `LIMIT` | `limit` with `price` | `GTC`, `IOC` |
| `STOP` | `market` with `stopLossPrice` | `GTC` |
| `STOP_LIMIT` | `limit` with `price` and `stopLossPrice` | `GTC`, `IOC` |

`stopLossPrice` is CCXT's conditional order namespace; Kraken maps it to
`stop-loss` and `stop-loss-limit` order types. `DAY` and `FOK` are rejected with
`UnsupportedOrderTypeError`.

### OKX linear swap order types and time in force

| Unified order type | CCXT payload | Parameters | Allowed time in force |
| --- | --- | --- | --- |
| `MARKET` | `market` | `clientOrderId` | `GTC` |
| `LIMIT` | `limit` with `price` | `clientOrderId`, `timeInForce` for non `GTC` | `GTC`, `IOC`, `FOK` |
| `STOP` | `market` | `algoClOrdId`, `triggerPrice` | `GTC` |
| `STOP_LIMIT` | `limit` with `price` | `algoClOrdId`, `triggerPrice` | `GTC` |

`reduce_only` is forwarded as `reduceOnly`. Trigger orders route through the
algo endpoint, where time in force is ignored, so only `GTC` is accepted for
them. Instruments are reported by contract value, and the exact `ctVal` is
carried as the instrument multiplier. Integral and fractional contract sizes
both map; no market is skipped because its size is not a whole number.

### Gate linear swap order types and time in force

| Unified order type | CCXT payload | Parameters | Allowed time in force |
| --- | --- | --- | --- |
| `MARKET` | `market` | `clientOrderId` | `GTC` |
| `LIMIT` | `limit` with `price` | `clientOrderId`, `timeInForce` for non `GTC` | `GTC`, `IOC` |
| `STOP` | trigger order on `price_orders` | `clientOrderId`, `triggerPrice` | `GTC` |
| `STOP_LIMIT` | trigger limit on `price_orders` | `clientOrderId`, `triggerPrice` | `GTC` |

Gate futures `tif` supports `gtc`, `ioc`, and `poc` only, so `FOK` is rejected
before any venue call. `reduce_only` is forwarded for closing legs. `STOP` and
`STOP_LIMIT` route through Gate's `price_orders` endpoints with
`params.trigger=True`; the trigger listing is a separate order space that open
and history reads combine with the regular one. A fired trigger spawns a child
order in the regular space whose fill joins through the `ao-` child text and a
direct `fetch_order` parent read. Trigger orders report `GTC` on read back
because the spawned child executes IOC at market.

### Derive linear swap order types and time in force

| Unified order type | CCXT payload | Parameters | Allowed time in force |
| --- | --- | --- | --- |
| `MARKET` | `market` | `subaccount_id`, `max_fee`, `signature_expiry_sec`, signed `limit_price` worst bound | `GTC` |
| `LIMIT` | `limit` with `price` | `subaccount_id`, `max_fee`, `signature_expiry_sec` | `GTC` |
| `STOP_LIMIT` | `limit` with `price` and `triggerPrice` | `subaccount_id`, `max_fee`, `signature_expiry_sec`, `trigger_price_type=mark` | `GTC` |

Every create is a signed request: `max_fee` is a required USDC ceiling the
venue checks against its computed fee floor, `signature_expiry_sec` is pinned
roughly 46 days out because ccxt's default sits exactly on the venue's upper
bound, and market orders sign `limit_price` as a worst price bound derived
from the mark widened by a fixed margin. Unified `STOP` is not declared:
Derive trigger orders are always limit orders carrying a trigger price, so
there is no market on trigger type. Only `GTC` is declared for every type;
`ioc`, `fok`, and `post_only` were never probed on the wire. `reduce_only`
is forwarded for closing legs, and `position_id` targeting is rejected
because the profile is net account mode only. Order level `take_profit` or
`stop_loss` attachments are rejected; Derive models protection as owned
reduce only trigger legs instead.

### Deribit linear swap order types and time in force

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
Deribit linear contracts are USDC margined perpetual swaps; the venue reports a
year 3000 sentinel as `expiration_timestamp`, which the behavior clears from
swap markets before instrument resolution so the shared swap rules apply.

### Rejected order features

The Kraken spot profile rejects these rather than approximating them:

- `reduce_only` orders.
- `position_id` targeting.
- Order level `take_profit` or `stop_loss` attachments.

The OKX linear swap profile rejects:

- `position_id` targeting: the profile is net account mode only.
- Order level `take_profit` or `stop_loss` attachments, which OKX models as
  separate algo orders.
- Any time in force outside the table above.

Each raises `UnsupportedOrderTypeError` before any venue call. A rejected OKX
submission that the venue returns as an order object with a non zero `sCode`
raises `InvalidOrderError` with the venue message.

The Gate linear swap profile rejects:

- `position_id` targeting: the profile is net account mode only.
- Order level `take_profit` or `stop_loss` attachments.
- Any time in force outside the table above.

The Derive linear swap profile rejects:

- `position_id` targeting: the profile is net account mode only.
- Order level `take_profit` or `stop_loss` attachments.
- `STOP` orders and any time in force outside the table above.

The Deribit linear swap profile rejects:

- `position_id` targeting: the profile is net account mode only.
- Order level `take_profit` or `stop_loss` attachments.
- Any time in force outside the table above.

### Client order IDs

Kraken accepts a dashed or plain UUID verbatim, or free text of at most 18
characters using letters, digits, `.`, `_`, `:`, and `-`. The adapter lowercases
UUIDs so the same core ID resolves to the same venue ID before and after a
restart. Any other ID raises `InvalidOrderError`.

OKX caps `clOrdId` and `algoClOrdId` at 32 alphanumeric characters, so the
adapter sends the core dashed UUID without its dashes. Regular orders use
`clOrdId`; trigger orders use `algoClOrdId`. A venue echo is rewritten back to
the dashed UUID. Free text is rejected rather than truncated.

Gate caps the order `text` field at 28 characters and requires a `t-` prefix;
ccxt adds the prefix only when the value does not already start with `t`. The
adapter sends `t-` plus the URL-safe base64 of the UUID's 16 raw bytes. The
encoding is reversible: a venue echo is rewritten back to the dashed UUID, and
anything else is returned verbatim. Free text is rejected rather than
truncated.

Derive echoes the order `label` verbatim but caps it well under the 36
characters of a dashed UUID, so the adapter sends the 32 lowercase hex
characters of the UUID — the same reversible encoding shape as OKX and
BingX. A venue echo is rewritten back to the dashed UUID; anything else,
including the adapter's own `ute<hash>` protection labels, is left verbatim.
Free text is rejected rather than truncated.

Deribit echoes the order `label` verbatim and accepts up to 64 characters, so
the adapter sends the 32 lowercase hex characters of the UUID — the same
reversible encoding shape as OKX, Gate, BingX, and Derive. A venue echo is
rewritten back to the dashed UUID; anything else is left verbatim. Free text
is rejected rather than truncated. Protection legs carry deterministic 28
character `ute` labels built from the position id hash, the side mask, and a
hash of the trigger prices and bases. User order ids cannot collide with that
shape because a UUID is sent as plain hex.

### Modify and cancel

`modify_order` amends a resting, unfilled limit order on Kraken spot. Only price
and quantity changes are accepted; stop price and attached take profit or stop
loss are rejected. The current order is fetched first and must still be open and
unfilled, so a fill race cannot turn an amendment into a different order. No OKX
profile certifies amendment, so an OKX modification is rejected before any venue
call.

`cancel_order` cancels by client order ID and re-queries the order so the result
carries the venue's own fill values. Kraken cancels through its `cl_ord_id`
field. OKX needs the market symbol and whether the order is a trigger order,
which the adapter remembers from submission or reads from the listing. Gate
cancellation resolves the order across both the regular and trigger order
spaces. Deribit cancellation scans the open listing and then order history, and
resolves a cancelled untriggered trigger through the trigger order history; a
repeated cancel returns the cancelled state without issuing a second venue
cancel.

### Submission recovery

`recover_order` resolves an outstanding submission through the venue's own
lookups. A known platform id is queried directly. Otherwise the order is sought
by client order ID among open orders, then recent closed orders. The adapter
reports an authoritative absence only when both lookups complete without a
match. If a resolved venue id echoes a different client order ID, the outcome is
indeterminate rather than absent.

OKX keeps regular order history for seven days. An OKX lookup tries the order by
client id using the remembered symbol and trigger flag, then scans open, closed,
and canceled listings for both order kinds. A submission older than the seven day
window resolves as indeterminate, not absent. Any lookup failure raises, so an
incomplete search is never reported as absence.

A Gate lookup scans the regular and trigger order spaces, open listings first
and then finished history, using the remembered symbol and trigger flag when
present. Listings page with the venue `offset`/`limit` parameters.

A Deribit lookup scans the open listing and then order history, matching the
echoed `label`. When the session remembers the venue id and symbol,
`get_order_state` is preferred because it serves every lifecycle state that it
reports, including cancelled orders. A cancelled untriggered trigger resolves
through the trigger order history when the listings do not surface it. Absence
is reported only when the open and history lookups complete; a lookup failure
raises. A snapshot is returned only when the echoed client order id matches the
submission.

`fetch_platform_order_snapshot` returns a snapshot only when the echoed client
order ID proves the entry belongs to this submission. Core uses it after an
indeterminate resolution, and an unresolved submission halts new exposure
through the core halt machine.

## Account state and reconciliation

```python
positions = await engine.fetch_positions()      # [] for spot
balances = await engine.fetch_balances()
orders = await engine.fetch_open_orders()
fills = await engine.fetch_fills()
```

- **Positions** are one entry per venue leg on derivatives. A spot profile
  returns an empty list without a venue call. An OKX position read asks for the
  swap instrument family explicitly, which the venue requires. A Gate leg id
  derives from the raw `open_time` field (`symbol:side:open_time_ms`); the REST
  `id` is a constant shared across contracts by margin tier and cannot identify
  a leg. A Derive leg id derives from `subaccount_id:symbol` because position
  rows carry no venue id; reads fan out over every risk universe subaccount.
  A Deribit leg id is synthesized as `<symbol>:<side>` because position rows
  carry no venue id or open time; rows are normalized from `size_currency`
  (falling back to `delta`), and flat rows reporting direction `zero` are
  dropped.
- **Balances** are keyed by currency. Deribit balances are rebuilt on a margin
  basis: `free` is `available_funds`, `used` is `initial_margin` plus
  `open_orders_margin` plus `locked_balance`, and `total` is their sum, so the
  venue equity including unrealized profit and loss is not forced into the free
  and used split.
- **Open orders** are keyed by client order ID where the venue echoes it. An
  order with no client order ID is keyed under a namespaced venue id so core's
  orphan policy sees it instead of losing it. A protection order this profile
  cannot represent is skipped and logged. OKX open orders combine the regular
  and trigger listings and page with the venue `after` order id cursor; a page
  that makes no progress raises instead of returning a partial listing. Gate
  open orders likewise combine the regular and `price_orders` trigger spaces
  and page with the venue `offset`/`limit` parameters. Derive open orders
  combine the regular and `get_trigger_orders` listings across every
  subaccount, because `get_order` answers only for open regular orders. Deribit
  open orders read `get_open_orders_by_currency` per settlement currency when
  no symbol is pinned; owned protection legs are skipped so they never enter
  the order mirror or stream.
- **Fills** are grouped by the client order ID they join to. Kraken trades carry
  the venue order id but not the client order ID, so fills join through open and
  closed order snapshots from the same pass. OKX fires a trigger into a child
  order, so its fills join through the child's `linkedAlgoOrd` and the algo id
  listing. Gate fires a trigger into a child order in the regular space; the
  child trade carries `text='ao-<parent order id>'`, which joins through the
  known order maps or a direct `fetch_order` read of the finished price order,
  with `info.trade_id` on a finished listing as the last fallback. After a
  restart with no session state the trades listing falls back to the settle
  scoped unfiltered call. Derive fills join through the order `label` echo,
  and a fired trigger settles in place so its fill carries the trigger's own
  order id. Deribit trade rows carry no client id, so fills read
  `fetch_my_trades` per candidate symbol and join through the venue order id
  map built from the session refs, open orders, and order history; on a flat
  book in a fresh session, finished order history supplies the candidate
  symbols. Unjoined trades keep a namespaced venue key and
  still reconcile by `platform_fill_id`.

Reads page through the venue with a bounded page budget. A malformed entry is
skipped and logged rather than aborting the whole snapshot.

## Market data

```python
from unified_trading_execution.trailing.types import CandleTimeframe

ticker = await engine.adapter.fetch_ticker(btc)
candles = await engine.adapter.fetch_candles(btc, CandleTimeframe.M1, limit=100)
```

Tickers expose last, bid, and ask for every market type and also mark for
derivatives. Candle timeframes are the intersection of the core set and what the
venue advertises after markets load. A disconnected adapter advertises nothing.
Candle reads return closed bars only, oldest first; one extra bar is requested
so dropping the forming bar still leaves the requested count. Fewer bars than
requested is allowed and is never padded with invented data.

## Private streams

Private streams are implemented behind evidence, not assumed. A profile turns
them on only when it certifies `STREAMS`; the adapter then builds the client
from `ccxt.pro` instead of `ccxt.async_support`. A profile without that evidence
stays on the REST client and reports stream methods as unavailable. OKX linear
swaps in the demo environment, Gate linear swaps on the testnet, BingX
linear swaps in the demo environment, Derive linear swaps on the testnet, and
Deribit linear swaps on the testnet certify `STREAMS`; no other shipped profile
does, and streams never downgrade silently to polling. The conformance harnesses
validate the supervisor with `--streams`, the position protection contract with
`--protection`, and synthetic trailing with `--trailing`.

Gate streams carry documented limitations recorded in its certification
record. Order and fill channels (`futures.orders`, `futures.usertrades`)
deliver live. The `futures.positions` channel pushes deltas with no
`open_time` or position id, so every delta is dropped rather than fabricate
leg identity; REST `fetch_positions` stays authoritative. The
`futures.balances` channel reports absolute totals and a change per event but
never `free`/`available`, and margin locks produce no message, so entries
normalize to empty and REST `fetch_balance` stays authoritative. Trigger
orders live on `futures.autoorders`, which is not subscribed; a resting
trigger's lifecycle is covered by REST reconcile, proven by the recorded
`--trigger-fire` and `--restart-backfill` runs.

Derive streams carry documented limitations recorded in its certification
record. `prepare_streams` pins `options['subaccount_id']` to the funded
subaccount because the private channels are `<subaccount_id>.orders`/
`.trades`/`.positions` — one subaccount each — so stream coverage is one
margin pool while REST reads cover the whole wallet. The positions channel
pushes balance deltas only, with no position id or prices, so every delta is
dropped and REST `fetch_positions` stays authoritative. The balances
channel is not subscribed at all: it is subaccount scoped while the unified
account spans many, and it carries totals without the margin in use, so
`supports_balance_stream` returns `False` and REST `fetch_balance` is the
only balance source.

Deribit streams carry documented limitations recorded in its certification
record. The pinned class exposes no `watch_positions` method for Deribit, so
there is no position channel and REST `fetch_positions` stays authoritative;
the conformance harness prints an expected `SKIP` for the position check. The
balance watch covers the configured currencies (BTC, ETH, SOL, and USDC by
default) and publishes only the currency each push names, never treating the
partial snapshot as evidence about other currencies. Order and trade channels
stream lifecycle and fill updates on the shared order space, so resting trigger
states and fired fills stream through the same translation as REST.

The supervisor runs one task per channel the pinned class exposes:

| Channel | Watch | Event |
| --- | --- | --- |
| Orders | `watch_orders` | `OrderStatusEvent` per accepted order state |
| Fills | `watch_my_trades` | `FillEvent` per accepted execution |
| Balance | `watch_balance` | `BalanceUpdateEvent` per named currency |
| Positions | `watch_positions` (derivatives only) | `PositionUpdateEvent` per leg |

Orders and fills are the minimum; without both watch methods no supervisor
starts and the capability matrix keeps streams denied. Stream translations reuse
the REST path, so a live update and a snapshot cannot disagree about a field. For
a venue such as OKX the translation also carries the venue exchange id, so a
streamed order rejoins the same dashed client order id and raw status as a REST
read.

Updates are deduplicated per identity. A record older than the last applied one
for the same order, position leg, or currency is stale and dropped; an exact
duplicate at the same venue timestamp is dropped; a changed snapshot at an equal
timestamp is accepted, because venues report millisecond collisions. Fills
dedupe by venue execution id, so the same execution is never published twice.

A partial balance snapshot publishes only the currencies it names. It is never
read as evidence that an unnamed currency went to zero; reconciliation owns
that judgement. A streamed position without a venue position id is rejected,
because symbol and side alone do not identify a position lifetime.

A failed channel retries with capped backoff and never stops the other channels.
The first failure announces the stream as disconnected; once every channel has
delivered again the adapter runs a REST gap repair (open orders and fills since
the outage, deduped) and then announces the stream as connected. That
false to true transition is what asks core to reconcile the gap. There is no
silent polling fallback: if a profile does not certify streams, it reports them
as unavailable and stays on REST reads.

## Rate limits

CCXT keeps its own weighted limiter per client. The adapter reports what it can
honestly say about its own share of the venue budget, with three provenance
tiers:

| Provenance | Meaning |
| --- | --- |
| `observed` | The venue reported remaining requests, a reset window, or a retry delay |
| `estimated` | Derived from CCXT's pacing; one request per pacing interval |
| `opaque` | The client has no pacing information; one slot per second is still reported |

CCXT's limiter only sees this client. Several clients on one account, or several
processes behind one IP, share venue limits the tracker cannot observe. Keep
their combined rate below the certified budget.

## Numeric fidelity

Amounts, prices, and stop prices are formatted by the connected client's own
precision helpers and sent to the venue as strings. Responses are parsed through
a string based `Decimal` path. No float is stringified on the way to the venue
and no float is introduced from a venue response.

## Errors

CCXT exceptions are translated into the core hierarchy before they cross the
adapter boundary:

| CCXT error | Core error |
| --- | --- |
| `OrderNotFound` | `OrderNotFoundError` |
| `DuplicateOrderId` | `DuplicateOrderIdError` |
| `InsufficientFunds` | `InsufficientBalanceError` |
| `BadSymbol` | `InvalidSymbolError` |
| `MarketClosed` | `MarketClosedError` |
| `InvalidOrder` | `InvalidOrderError` |
| `RateLimitExceeded`, `DDoSProtection` | `RateLimitError` |
| `NetworkError` | `PlatformConnectionError` |
| `NotSupported` on an order mutation | `UnsupportedOrderTypeError` |
| Any other `BaseError` | `PlatformError` |

Unknown vendor exceptions become `PlatformError` with a small sanitized context
dictionary. The raw exception object is not retained; only the class name and a
truncated message cross the boundary.

## Limitations

- No shipped profile is enabled for live funds. Kraken spot is a `candidate`.
  OKX linear swaps are usable only in the demo environment and only in net
  account mode, and are certified after the recorded demo runs. Gate linear
  swaps are usable only on the venue testnet and only in net account mode,
  recorded as `sandbox_validated`. BingX linear swaps are usable only in the
  demo environment and only in net account mode. Derive linear swaps are
  usable only on the venue testnet and only in net account mode. Deribit linear
  swaps are usable only on the venue testnet and only in net account mode.
- Position protection is certified for OKX linear swaps in a net account by the
  recorded demo run, for Gate linear swaps by the recorded testnet
  `--protection` run, for BingX linear swaps by the recorded demo run, for
  Derive linear swaps by the recorded testnet run, and for Deribit linear swaps
  by the recorded testnet run. Every other reviewed profile is unsupported.
- Native position scoped trailing is unsupported. Synthetic trailing is
  certified over the OKX, Gate, BingX, Derive, and Deribit owned protection,
  and the matrix reports it because those profiles certify protection and
  trailing.
- Fill backfill after a restart falls back to the settle scoped trades listing
  only when the adapter knows no symbols. If another symbol still has a
  position or open order, a fill for a symbol that closed while the adapter was
  down can be missed in the fill record and trigger order status. Position and
  balance reconciliation still heal the stored state.
- Private streams run only for a profile that certifies `STREAMS`. OKX linear
  swaps in the demo environment, Gate linear swaps on the testnet, BingX
  linear swaps in the demo environment, Derive linear swaps on the testnet, and
  Deribit linear swaps on the testnet certify it; other shipped profiles do
  not. Streams never downgrade silently
  to polling. Gate position and balance channels are subscribed but publish
  nothing by design, and its trigger orders are covered by REST reconcile
  rather than streams. Derive subscribes orders, fills, and positions on one
  pinned subaccount; position deltas are dropped and the balance channel is
  not subscribed, so positions and balances are REST authoritative. Deribit has
  no position channel, so positions stay REST authoritative while orders,
  fills, and balance stream.
- Symbol resolution is exact. Unknown, inactive, and ambiguous markets are
  rejected; the adapter does not guess a market from a similar name.
- Only Kraken spot, OKX linear swap, Gate linear swap, BingX linear swap,
  Derive linear swap, and Deribit linear swap order mapping is reviewed. Any
  other exchange or market family is rejected until its own mapping is
  documented and tested.
- `oanda` and `polymarket` are excluded from CCXT use, and tuples already served
  by a native adapter are rejected.

## Upgrades and re-certification

The `ccxt` extra pins an exact release. Treat a bump as a new certification
input, not a routine dependency update:

1. Read the CCXT changelog for the affected exchange classes.
2. Re-run the unit and contract suites against the new pin.
3. Re-validate any profile whose venue behavior changed.
4. Mark a profile `stale` when a relevant CCXT or venue API change invalidates
   its evidence, then re-review it before promoting it again.
5. Update the version pin and the release notes together.

## Testing the adapter package

The adapter source lives in the core distribution. The test harness
`packages/adapter-ccxt` holds the tests and installs the pinned release:

```bash
pip install -e packages/core
pip install -e packages/adapter-ccxt
pytest packages/adapter-ccxt/tests
```

The suite covers profile selection, capability reporting, order translation,
recovery, reconciliation, market data, rate limits, the read only probe, private
stream translation and supervision, the owned position protection contract,
synthetic trailing over that protection, and the explicit unsupported native
trailing contract. It uses deterministic fakes for
the vendor client; no live account is used.
