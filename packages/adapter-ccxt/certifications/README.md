# CCXT profile certifications

Each file in this directory is the evidence record for one exact profile in the
shipped allowlist. A profile is added to `DEFAULT_PROFILE_REGISTRY` only when its
record exists here.

## What a record contains

- The exact profile key: exchange id, market type, subtype, and environment.
- The evidence status and what was actually run to reach it.
- The capabilities the profile certifies, and the capabilities it does not.
- The verified order, identifier, environment, and reconciliation behavior.
- The known limits, including instruments the profile cannot represent.
- The remaining promotion steps, when the status is below `certified`.

## Status meaning

The status names the strongest evidence that exists, not the intent to test:

| Status | Evidence |
| --- | --- |
| `docs_reviewed` | Venue documentation and CCXT behavior read and matched to the adapter contract |
| `mock_tested` | The mapping is proven against deterministic fakes in `packages/adapter-ccxt/tests` |
| `sandbox_validated` | The same behavior is proven against the venue test environment |
| `certified` | Venue validation is signed off for release |

A record must not claim a status its evidence does not support. A mock test
proves the adapter maps the venue shape correctly; it does not prove the venue
accepts the request. Promotion past `mock_tested` needs a recorded run against
the venue environment.

## Current records

| Record | Profile | Status |
| --- | --- | --- |
| [okx-swap-linear.md](okx-swap-linear.md) | OKX linear swaps, demo, net account mode | `certified` |
| [gate-swap-linear.md](gate-swap-linear.md) | Gate linear swaps, testnet, net account mode | `sandbox_validated` |
| [bingx-swap-linear.md](bingx-swap-linear.md) | BingX linear swaps, demo, net account mode | `certified` |
| [derive-swap-linear.md](derive-swap-linear.md) | Derive linear swaps, testnet, net account mode | `certified` |
| [deribit-swap-linear.md](deribit-swap-linear.md) | Deribit linear swaps, testnet, net account mode | `certified` |
| Kraken spot | Kraken spot, live | `candidate` (no record yet) |

Kraken spot remains a `candidate` in the shipped allowlist and has no
certification record. It stays denied until its first slice passes a venue test.

## In scope catalog inventory

The adapter serves only exact reviewed profiles. This section classifies the
whole CCXT 4.5.95 catalog so an unreviewed exchange is visibly denied instead of
silently absent. A catalog listing is never evidence: the CCXT `has` flags scope
the inventory only, and the adapter never enables a feature from them.

Scope rules:

- In scope: crypto exchange ids present in the pinned CCXT catalog.
- Excluded venues: brokers and prediction markets. Their account and settlement
  models differ from a crypto order venue, so no CCXT profile may represent
  them.
- Native covered tuples: an exact profile already served by a first party
  adapter. The registry refuses the tuple, and no other profile may take it
  over. Other market families on the same exchange stay in scope and need their
  own review.
- Reviewed profiles: the entries in `DEFAULT_PROFILE_REGISTRY`, listed under
  [Current records](#current-records). Only these may construct a client.
- Everything else: `candidate`, and denied. No profile exists, so
  `CcxtProfileRegistry.resolve` raises `UnsupportedProfileError`.

### Native covered tuples

These exact tuples are served by the native adapters. The CCXT registry rejects
them when it is constructed:

| Exchange | Market type | Subtype |
| --- | --- | --- |
| `binance` | spot | none |
| `binance` | swap | `linear` |
| `binance` | swap | `inverse` |
| `bybit` | swap | `linear` |
| `bybit` | swap | `inverse` |
| `hyperliquid` | swap | none |

Remaining in scope on those exchanges: `binance` future and option,
`bybit` spot, future, and option, and `hyperliquid` spot. Each is a separate
profile that inherits nothing from a covered tuple.

### Excluded venues

| Venue | Reason |
| --- | --- |
| `polymarket` | Prediction market, present in the pinned catalog |
| `interactivebrokers` | Broker, covered by the native `ibkr` adapter |
| `oanda` | Broker, absent from the pinned catalog and excluded defensively |

### Candidate catalog inventory (CCXT 4.5.95)

Every row below is `candidate` and denied because no reviewed profile exists.
The market families come from the pinned CCXT `has` flags and describe what the
venue advertises, not what this adapter certifies.

| Exchange id | Market families | Status |
| --- | --- | --- |
| `alpaca` | spot | candidate (denied) |
| `apex` | swap | candidate (denied) |
| `aster` | spot, swap | candidate (denied) |
| `backpack` | spot, swap | candidate (denied) |
| `bequant` | spot | candidate (denied) |
| `bigone` | spot, swap | candidate (denied) |
| `binancecoinm` | swap, future | candidate (denied) |
| `binanceus` | spot | candidate (denied) |
| `binanceusdm` | swap, future | candidate (denied) |
| `bit2c` | spot | candidate (denied) |
| `bit2me` | spot | candidate (denied) |
| `bitbank` | spot | candidate (denied) |
| `bitbns` | spot | candidate (denied) |
| `bitfinex` | spot, swap | candidate (denied) |
| `bitflyer` | spot | candidate (denied) |
| `bitget` | spot, swap | candidate (denied) |
| `bithumb` | spot | candidate (denied) |
| `bitopro` | spot | candidate (denied) |
| `bitrue` | spot, swap | candidate (denied) |
| `bitso` | spot | candidate (denied) |
| `bitstamp` | spot, swap | candidate (denied) |
| `bitteam` | spot | candidate (denied) |
| `bittrade` | spot | candidate (denied) |
| `bitvavo` | spot | candidate (denied) |
| `blockchaincom` | spot | candidate (denied) |
| `blofin` | swap | candidate (denied) |
| `btcbox` | spot | candidate (denied) |
| `btcmarkets` | spot | candidate (denied) |
| `btcturk` | spot | candidate (denied) |
| `btse` | spot, swap, future | candidate (denied) |
| `bullish` | spot, swap, future, option | candidate (denied) |
| `bybiteu` | spot | candidate (denied) |
| `bybitid` | spot, swap, future, option | candidate (denied) |
| `cex` | spot | candidate (denied) |
| `coinbase` | spot, swap, future | candidate (denied) |
| `coinbaseexchange` | spot | candidate (denied) |
| `coinbaseinternational` | spot, swap, future, option | candidate (denied) |
| `coincheck` | spot | candidate (denied) |
| `coinmate` | spot | candidate (denied) |
| `coinone` | spot | candidate (denied) |
| `coinsph` | spot | candidate (denied) |
| `coinspot` | spot | candidate (denied) |
| `cryptocom` | spot, swap, future | candidate (denied) |
| `cryptomus` | spot | candidate (denied) |
| `deepcoin` | spot, swap | candidate (denied) |
| `delta` | spot, swap, option | candidate (denied) |
| `digifinex` | spot, swap | candidate (denied) |
| `dydx` | swap | candidate (denied) |
| `extended` | swap | candidate (denied) |
| `fmfwio` | spot, swap | candidate (denied) |
| `foxbit` | spot | candidate (denied) |
| `gateeu` | spot | candidate (denied) |
| `gemini` | spot, swap | candidate (denied) |
| `grvt` | swap | candidate (denied) |
| `hashkey` | spot, swap | candidate (denied) |
| `hibachi` | swap | candidate (denied) |
| `hitbtc` | spot, swap | candidate (denied) |
| `hollaex` | spot | candidate (denied) |
| `htx` | spot, swap, future | candidate (denied) |
| `independentreserve` | spot | candidate (denied) |
| `indodax` | spot | candidate (denied) |
| `krakenfutures` | swap, future | candidate (denied) |
| `kucoin` | spot, swap, future | candidate (denied) |
| `kucoinfutures` | swap, future | candidate (denied) |
| `latoken` | spot | candidate (denied) |
| `lbank` | spot | candidate (denied) |
| `lighter` | spot, swap | candidate (denied) |
| `luno` | spot | candidate (denied) |
| `mercado` | spot | candidate (denied) |
| `mexc` | spot, swap | candidate (denied) |
| `modetrade` | swap | candidate (denied) |
| `mudrex` | swap | candidate (denied) |
| `myokx` | spot, swap | candidate (denied) |
| `nado` | spot, swap | candidate (denied) |
| `ndax` | spot | candidate (denied) |
| `okxus` | spot | candidate (denied) |
| `onetrading` | spot, swap, future | candidate (denied) |
| `p2b` | spot | candidate (denied) |
| `pacifica` | spot, swap | candidate (denied) |
| `paradex` | spot, swap, option | candidate (denied) |
| `paymium` | spot | candidate (denied) |
| `phemex` | spot, swap | candidate (denied) |
| `poloniex` | spot, swap | candidate (denied) |
| `revolutx` | spot | candidate (denied) |
| `tokocrypto` | spot | candidate (denied) |
| `toobit` | spot, swap | candidate (denied) |
| `upbit` | spot | candidate (denied) |
| `weex` | spot, swap | candidate (denied) |
| `whitebit` | spot, swap | candidate (denied) |
| `woo` | spot, swap | candidate (denied) |
| `woofipro` | swap | candidate (denied) |
| `xt` | spot, swap, future | candidate (denied) |
| `zaif` | spot | candidate (denied) |
| `zebpay` | spot, swap | candidate (denied) |

### Batch selection rules

- One branch per bounded batch, named
  `feature/ccxt-certify-<exchange-id>-<market-subtype>`, for example
  `feature/ccxt-certify-bitget-swap-linear`.
- Order a batch by liquidity and evidence cost: reviewed spot first, then linear
  swaps, then inverse swaps, then dated futures and options.
- Each profile needs its own record and its own venue run. A capability proven
  on one market family of an exchange never carries to another family, another
  subtype, or another environment.
- A batch is done when every profile in it is either certified with a record or
  rejected or suspended with a written reason. Unreviewed catalog entries stay
  denied.
- Mark a profile `stale` when a CCXT bump or a venue change invalidates its
  evidence. A `stale` profile is denied until it is reviewed again.

### Regenerating the inventory

The catalog changes with the CCXT pin. Regenerate the candidate table from the
pinned release and update this file in the same change that bumps the pin:

```bash
/home/neurog/miniforge3/envs/ute/bin/python - <<'PY'
import ccxt
skip = {"oanda", "polymarket", "interactivebrokers", "binance", "bybit",
        "hyperliquid", "kraken", "okx"}
for exchange_id in sorted(ccxt.exchanges):
    if exchange_id in skip:
        continue
    has = getattr(ccxt, exchange_id)({"enableRateLimit": False}).has
    families = [f for f in ("spot", "swap", "future", "option") if has.get(f)]
    print(exchange_id, ", ".join(families))
PY
```

