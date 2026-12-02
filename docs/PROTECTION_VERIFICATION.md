# Protection order verification

The service verifies take-profit and stop-loss coverage independently against the latest attributable exposure for the reserved symbol. Initial attachment, monitor checks, and post-placement reads use the same checks. Each order must match its acknowledged exchange ID and client ID, order family, symbol, closing direction, and position side. A matching acknowledgement records ownership evidence. Coverage requires a subsequent open-order snapshot. [Issue #17](https://github.com/shivpatel-dev/binance-futures-trading-system/issues/17) · [Entry admission and position ownership](ENTRY_OWNERSHIP.md)

## Ordinary take-profit

Take-profit uses an ordinary `LIMIT` order with `GTC` and a status of `NEW` or `PARTIALLY_FILLED`. The reported price must equal the intended tick-normalized limit price. Remaining quantity is `origQty - executedQty` using exact decimal arithmetic. The executed quantity must agree with the reported status and may never exceed the original quantity. The remaining quantity must equal current attributable exposure. For example, an original quantity of 5 with 2 already executed covers a remaining exposure of 3. Smaller and larger remaining quantities both fail verification. [Current All Open Orders](https://developers.binance.com/docs/derivatives/usds-margined-futures/trade/rest-api/Current-All-Open-Orders)

In one-way mode the limit must close through the `BOTH` position side with `reduceOnly: true`. In hedge mode it must close the exact leg using `SELL/LONG` or `BUY/SHORT`, with `reduceOnly: false` in the response. The submission omits the unsupported `reduceOnly` parameter in hedge mode. An ordinary limit requires `closePosition: false`. [New Order](https://developers.binance.com/docs/derivatives/usds-margined-futures/trade/rest-api/New-Order)

## Conditional stop-loss

Stop-loss uses a conditional algo `STOP_MARKET` with `algoStatus: NEW`. Its `triggerPrice` must equal the intended tick-normalized stop price. Its `workingType` must match `WORKING_TYPE`, and its `priceProtect` flag must be false, the default for the existing submission. A transitional or terminal status, a spawned ordinary order ID, or a positive trigger timestamp cannot establish armed protection. The algo's `actualOrderId` links to an ordinary order without transferring its ownership. [Current All Algo Open Orders](https://developers.binance.com/docs/derivatives/usds-margined-futures/trade/rest-api/Current-All-Algo-Open-Orders) · [Query Algo Order](https://developers.binance.com/docs/derivatives/usds-margined-futures/trade/rest-api/Query-Algo-Order)

- A close-position stop must report `closePosition: true` and `reduceOnly: false`. Its closing direction and position side must target the entire attributable position. There is no fixed order quantity. The snapshot can omit the quantity or report zero.
- A quantity-based stop must report `closePosition: false` and a positive `quantity` equal to current attributable exposure. The one-way and hedge closing rules are the same as for the ordinary limit. An armed algo order uses its own `quantity` field. It has no ordinary cumulative execution amount to subtract.
- The runtime tries a close-position stop first. A quantity fallback still requires the existing explicit incompatible-parameter rejection and a fresh check of exposure, ownership, and protection.

[New Algo Order](https://developers.binance.com/docs/derivatives/usds-margined-futures/trade/rest-api/New-Algo-Order)

## Outcomes and mutation rules

| Outcome | Evidence and action |
| --- | --- |
| Verified | The acknowledged order meets the leg's contract and covers current attributable exposure. Both legs must verify before overall coverage is confirmed. |
| Absent | A trustworthy snapshot shows no order for the leg and no unresolved outcome for that leg. The existing placement path may submit the missing leg. |
| Inadequate | The owned order is visible but has incompatible coverage or settings. The service reports the leg and leaves that order in place. |
| Unknown | Evidence is unavailable, invalid, contradictory, transitional, or unresolved. The service defers protection writes and retains the symbol reservation when reconciliation remains unresolved. |

The service rechecks both legs after placement and uses a fresh snapshot before proceeding from a take-profit write to a stop write or to the quantity fallback. Unresolved observations remain recorded when a newly acknowledged order has yet to appear, or an owned row leaves the outcome unknown and later disappears. An ambiguous submission with no usable acknowledgement is recorded in memory and blocks further protection writes and release. Empty open-order snapshots alone cannot resolve it.

The position and order reads are separate observations. Orders can fill, trigger, disappear, or be affected by external activity between reads. Verification establishes coverage only from the available snapshot and offers no guarantee about future execution, liquidity, or fill price. Stable protection submission IDs, ambiguous write reconciliation, monitoring lifetime changes, ownership-scoped cleanup, and restart recovery remain deferred.
