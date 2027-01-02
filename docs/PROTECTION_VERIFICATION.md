# Protection order verification

The service verifies take-profit and stop-loss coverage independently against the latest attributable exposure for the reserved symbol. Initial attachment, monitor checks, and post-placement reads use the same checks. Each order must match its recorded exchange ID and client ID, order family, symbol, closing direction, and position side. A validated acknowledgement or targeted query records ownership evidence. Coverage requires fresh position and open-order snapshots. [Issue #17](https://github.com/shivpatel-dev/binance-futures-trading-system/issues/17) · [Issue #19](https://github.com/shivpatel-dev/binance-futures-trading-system/issues/19) · [Issue #21](https://github.com/shivpatel-dev/binance-futures-trading-system/issues/21) · [Entry admission and position ownership](ENTRY_OWNERSHIP.md)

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
| Absent | Trustworthy snapshots show no order for the leg, and any prior submission for that leg has a resolved outcome. The existing placement path may submit the missing leg while the repair window is open. |
| Inadequate | The owned order is visible but has incompatible coverage or settings. The service reports the leg and leaves that order in place. |
| Unknown | Evidence is unavailable, invalid, contradictory, transitional, or unresolved. The service defers protection writes and retains the symbol reservation when reconciliation remains unresolved. |

## Monitoring schedule and deferral

The single monitor runs an initial pass before trading admission opens. After each pass it waits up to five seconds for a websocket wakeup or shutdown. Each ordinary pass takes a snapshot of the active contexts and tries each symbol's lifecycle lock once without waiting. A worker waiting for entry confirmation can hold that lock. The monitor skips busy symbols and continues through the snapshot, even when every symbol is busy. After acquiring a lock it checks that the same context is still active before reconciling, verifying protection, or cleaning up.

A skipped check provides no new evidence and consumes no attempts. The reservation and unresolved state stay intact. Later passes reconsider the symbol while cooldowns and the original repair deadline continue to run. If the deadline passes during contention, the next check can record expiry and reconcile outstanding identities but cannot reopen repair.

The polling interval sets no upper bound on check latency. Repeated contention can defer a symbol across passes. Checks still run sequentially, and shared SDK requests, external I/O, and read retries can delay other symbols. After workers and the monitor drain, final shutdown reconciliation takes each symbol lock with blocking acquisition. [Issue #35](https://github.com/shivpatel-dev/binance-futures-trading-system/issues/35)

## Monitoring expiry and operator handoff

The service records the confirmed terminal entry quantity and usable average price before attempting protection. At that point it starts one 600-second monotonic repair window for the lifecycle. Failed or successful placement, subsequent monitor passes, targeted lookups, and websocket wakeups use the original deadline. Each take-profit, stop-loss, and quantity fallback write checks the deadline at the SDK request boundary. A request already started may finish and contribute evidence.

Protection starts unverified. During the window, both legs must verify against positive attributable exposure in the same check for overall coverage to be verified. An inadequate leg, an unavailable or contradictory snapshot, or a position change that invalidates the earlier check leaves coverage unresolved. Flatness is evaluated for cleanup separately from protection coverage.

- **Normal expiry** applies when the latest available coverage observation verified both legs. Automatic repair and regular coverage checks end. The retained verification describes the last observation. Continuing protection and position closure require fresh evidence.
- **Operator handoff** applies when coverage is unverified, inadequate, partially verified, or unknown at expiry. The service alerts once with the symbol, entry client and exchange IDs, confirmed quantity, last-known attributable exposure and leg outcomes, and unresolved submission identities when available. These are retained observations. The operator must reconcile the entry, the applicable position legs, and the ordinary and algo orders in the intended account and environment before resuming activity on the unresolved symbol.

Both expiry states retain the reservation and entry and submission evidence. Existing bounded read-only reconciliation may still resolve protection identities and improve retained observations. Its three-cycle budget and five-second cooldown continue across expiry. Late recovery leaves the repair window closed and any established operator handoff in effect. The runtime leaves orders and exposure in place. Cleanup still requires resolved entry ownership, trustworthy flatness, and clear ordinary and algo order snapshots with no unresolved submissions or ownership conflict. See [Entry admission and position ownership](ENTRY_OWNERSHIP.md).

Monitoring state, reservations, observations, and retry budgets are process-local. Restart discards them. Reconcile unresolved symbols before resuming signal processing after a restart. [Issue #23](https://github.com/shivpatel-dev/binance-futures-trading-system/issues/23)

During orderly shutdown, in-flight work and the final reconciliation pass may still attach or verify protection for eligible confirmed fills. The checks use the original repair deadline and remaining reconciliation budgets. Shutdown stops new cleanup cancellations at the SDK request boundary. An authorized cancellation retains its response and follow-up checks. Local handoff records describe the last observed coverage and retain unresolved protection identities for the operator. [Shutdown and operator handoff](../README.md#shutdown-and-operator-handoff)

## Placement outcomes

Initial placement, repairs and explicit-quantity stop fallbacks use [current exchange filters](../README.md#new-entry-eligibility). Each leg normalizes the original target and any applicable quantity using one snapshot. If that snapshot expires or is replaced while waiting for SDK authorization, the adapter blocks the write before registering a submission. A later eligible repair can refresh the filters within the original 600-second window.

New-entry restrictions alone do not block protection. Missing or invalid filters defer placement and leave the reservation and any prior submission evidence intact. Position and order observation, verification against the original intents, reconciliation and authorized cleanup remain independent of the metadata cache.

The placement log records independent outcomes for take-profit and stop-loss on each pass. A leg can be unattempted, fail a local check before submission, receive a definitive rejection or a validated acknowledgement, or have an ambiguous submission. Each submitted order retains its intent and any validated acknowledgement within the entry lifecycle, including when the other leg fails. A quantity fallback has its own submission record. Coverage still requires a fresh position and open-order observation after handled placement outcomes. For example, a rejected take-profit can be absent while a stop verifies, leaving overall protection unconfirmed.

Take-profit is attempted first when both legs are absent. After a validated take-profit acknowledgement, definitive rejection, or a local failure established to affect only take-profit, the service refreshes position mode, exposure, and both order snapshots before considering the stop. A stop write requires the same reserved entry lifecycle, positive attributable exposure, trustworthy ownership and coverage observations, and an absent stop. Existing verified and inadequate stops stay in place. A flat position, ownership conflict, unavailable or malformed recheck, or unresolved protection blocks the write. A compatible close-position rejection requires the same fresh checks before a quantity fallback.

An ambiguous write, including a malformed acknowledgement, retains its original intent and blocks further protection writes and symbol release pending reconciliation. Unexpected programming errors surface through the runtime while preserving any registered intent and validated acknowledgements. During the existing repair window, the monitor can revisit genuinely absent legs independently. Read-only reconciliation remains subject to the existing cooldown and lookup budget.

## Submission identity and reconciliation

Before each protection write, the service records an immutable intent within the reserved entry lifecycle. The intent includes the symbol, order family and type, closing direction, position side, normalized price, fixed quantity where applicable, closing flags, and stop trigger settings. Each submission receives a new `bfts`-prefixed UUID, including quantity fallbacks and replacements.

| Protection leg | Submission | Targeted read |
| --- | --- | --- |
| Ordinary TP | `POST /fapi/v1/order` with `newClientOrderId` | `GET /fapi/v1/order` with `symbol` and `origClientOrderId` |
| Conditional SL | `POST /fapi/v1/algoOrder` with `clientAlgoId` and `triggerPrice` | `GET /fapi/v1/algoOrder` with `clientAlgoId`, validating the returned symbol |

The pinned SDK routes `STOP_MARKET` through the algo submission endpoint and retains the application-supplied `clientAlgoId`. The adapter uses the SDK's dedicated algo query method. Exchange IDs and client IDs are scoped to the lifecycle and order family. [New Order](https://developers.binance.com/docs/derivatives/usds-margined-futures/trade/rest-api/New-Order) · [Query Order](https://developers.binance.com/docs/derivatives/usds-margined-futures/trade/rest-api/Query-Order) · [New Algo Order](https://developers.binance.com/docs/derivatives/usds-margined-futures/trade/rest-api/New-Algo-Order) · [Query Algo Order](https://developers.binance.com/docs/derivatives/usds-margined-futures/trade/rest-api/Query-Algo-Order)

- Local preparation and the dry-run guard precede submission. An HTTP 400 response with an allowlisted rejection code resolves that write. The existing compatible parameter rejections allow a close-position stop to fall back to a quantity stop after fresh safety checks.
- Acknowledgements and targeted queries must match the original intent and client identity, plus the exchange ID once known. Transport failures, duplicate-ID errors, unrecognized errors, and malformed or contradictory responses retain uncertainty. Each mutation is attempted once. Client IDs support recovery and carry no permanent idempotency guarantee.
- The monitor looks up unresolved identities before attributing matching open-order rows. A recovered identity can verify coverage only after a fresh position read and a corroborating open-order snapshot pass the existing order and coverage checks. Empty listings and order-not-found responses leave the submission unresolved.
- Replacement of a previously submitted order requires an intent-matching terminal query, no open row for that identity, and fresh ownership and exposure checks. For ordinary TP, attributable exposure cannot exceed the submitted quantity left after execution. For algo SL, cancellation or expiry must explicitly show no trigger or spawned-order evidence. Triggered, transitional, or trigger-rejected algo orders remain unresolved. The algo's `actualOrderId` does not confer ownership of the ordinary order. Existing inadequate orders remain in place.
- Each unresolved submission episode allows up to three targeted reconciliation cycles. An unsuccessful cycle starts a five-second cooldown at completion. Bounded read retries remain inside each cycle. Websocket wakeups and repeated monitor or cleanup passes use the same budget. Read-only reconciliation continues after the ten-minute repair window, including during flat cleanup.

After exhaustion, the service alerts once with the symbol, family, client ID, and exchange ID when known. It retains the intent and reservation for operator reconciliation. Inspect the relevant account and environment, the position, and both order families before resuming activity on that symbol. Process restart discards the intent, observations, and retry budget. Triggered downstream order reconciliation and persistent recovery remain separate work.

For ordinary take-profit, the service retains the highest validated cumulative execution across acknowledgements, targeted queries, and open-order snapshots that match the order identity and original intent. An observation can increase that amount while leaving a contradictory terminal outcome unresolved. Later observations reporting less execution cannot resolve the submission.

Position and order reads are separate observations. Orders can fill, trigger, disappear, or be affected by external activity between reads. Verification establishes coverage from the available snapshots and offers no guarantee about future execution, liquidity, or fill price.

## Cleanup of owned protection

Once the entry outcome is resolved, cleanup requires a fresh, trustworthy position mode, explicit flatness of every applicable position leg, and valid ordinary and algo open-order snapshots. The service verifies the active order's identity and original intent within the reserved lifecycle and configured account and environment. Unknown or conflicting ownership and unresolved exchange outcomes prevent further mutations. A referenced downstream order keeps its own identity and ownership requirements.

| Family | Individual cancellation | Acknowledgement | Targeted read |
| --- | --- | --- | --- |
| Ordinary TP | `futures_cancel_order`, `DELETE /fapi/v1/order`, with `symbol` and `orderId` | Matching symbol, exchange ID, client ID, and original order intent with `CANCELED` status and consistent execution quantities | `GET /fapi/v1/order` with `symbol` and `origClientOrderId` |
| Conditional SL | `futures_cancel_algo_order`, `DELETE /fapi/v1/algoOrder`, with `clientAlgoId` | Matching algo ID and client algo ID with the documented success code and message | `GET /fapi/v1/algoOrder` with `clientAlgoId`, validating the returned symbol |

The algo cancel uses the client identity because the documented endpoint accepts no symbol parameter and numeric algo IDs are scoped to symbols. The pinned SDK forwards the parameters on these signed routes. [Cancel Order](https://developers.binance.com/docs/derivatives/usds-margined-futures/trade/rest-api/Cancel-Order) · [Cancel Algo Order](https://developers.binance.com/docs/derivatives/usds-margined-futures/trade/rest-api/Cancel-Algo-Order)

The service records one cancellation attempt per owned order before sending the request. Acceptance, rejection, a lost reply, or a malformed acknowledgement all lead to an immediate targeted read of the original order. Resolution requires consistent terminal evidence from that read and fresh position and open-order observations. The service keeps the highest validated ordinary execution quantity and retains algo trigger evidence. Triggered or transitional algo results, an outstanding row, and order-not-found without terminal evidence all leave the cancellation unresolved.

Acknowledgement validation and evidence retention are independent. An ordinary cancellation response with a valid order snapshot can raise the execution high-water mark or establish a terminal status even when it does not acknowledge cancellation. A later query that reports less execution or contradicts the observed terminal status leaves cleanup unresolved. An algo cancellation response can establish trigger evidence when both algo IDs match and any supplied symbol or original-intent fields agree. That evidence remains recorded if a later query reports an untriggered terminal state. Mismatched identities or intent fields provide no evidence for the owned order.

Each cancellation episode gets up to three read-only reconciliation cycles, with at least five seconds from completion of a failed cycle to the next. Transport retry bounds still apply. Monitor passes, cleanup calls, and websocket wakeups share the same cancellation budget. Submission reconciliation keeps its own existing budget. Unresolved cancellation blocks new cancellation and protection writes for the symbol. The service alerts once for an exhausted order and retains its reservation and evidence for operator reconciliation.

After each attempted cancellation, the service refreshes mode, position, and both open-order snapshots before another cancellation. Independently resolved cancellations remain recorded if later cleanup fails. Reservation release requires explicit flatness, empty snapshots of both order families, and resolved entry, submission, cancellation, and ownership state. Cleanup may continue after monitoring expiry with the original repair deadline and handoff state intact. Separate exchange reads and writes leave a race with external account activity. Ownership and reconciliation evidence are process-local.
