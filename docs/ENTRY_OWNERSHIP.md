# Entry admission and position ownership

Approved architecture decision. [Issue #9](https://github.com/shivpatel-dev/binance-futures-trading-system/issues/9)

## Context and current behavior

Exchange positions report aggregate exposure for a symbol and position side. Overlapping entries, an ambiguous submission, or another order manager can make it unclear which activity caused that exposure and which orders belong to a trade. A consistent ownership contract is needed before admission, reconciliation, protection, and cleanup can use the same lifecycle boundaries.

`TradingService` implements exclusive entry admission, in-memory entry reconciliation, protection verification, and ownership-scoped protection cleanup. [Issue #11](https://github.com/shivpatel-dev/binance-futures-trading-system/issues/11) · [Issue #13](https://github.com/shivpatel-dev/binance-futures-trading-system/issues/13) · [Issue #15](https://github.com/shivpatel-dev/binance-futures-trading-system/issues/15) · [Issue #25](https://github.com/shivpatel-dev/binance-futures-trading-system/issues/25) · [Trading service](../binance_bot/trading.py) · [Exchange adapter](../binance_bot/exchange.py)

## Approved ownership model and admission

Allow at most one bot-owned trade lifecycle per `(account, exchange environment, symbol)`. That lifecycle includes pending entry intent, unresolved submission, exposure, protection, and cleanup. Reject overlapping same-side and opposite-side signals, including signals for the other leg in hedge mode. Admission decisions for different symbols are independent.

Serialize admission decisions for the same ownership key. An existing reservation or unresolved ownership blocks admission. Before authorizing an entry mutation, establish all of the following for the same account, environment, and symbol:

- The position mode is known and every applicable leg is flat. In one-way mode the `BOTH` amount must be zero. In hedge mode both `LONG` and `SHORT` amounts must be zero, even when the signal would use only one leg.
- The ordinary open-order and conditional/algo open-order snapshots are both trustworthy and empty. An external, unattributed, or previously owned outstanding order blocks a fresh lifecycle, even when the position is flat.
- The mode, position, and both order snapshots are sufficiently current, complete, valid, and mutually consistent for the decision. Reads that fail or return stale, missing, malformed, mismatched, or contradictory data leave state unknown and block admission.

Reserve the symbol and record the stable client-generated entry identity within the serialized admission decision, before submitting the entry. Keep the reservation through reconciliation and cleanup.

## Ownership lifecycle and release

| State | Required handling |
| --- | --- |
| Reserved entry intent | Record what the bot intends to submit. The reservation alone conveys no evidence of exchange acceptance. |
| Submission uncertain | Retain ownership and reconcile with the original client identity. A lost or malformed acknowledgement, timeout, or inconclusive lookup leaves the submission unresolved. Block another entry and any blind replay. |
| Entry confirmed | Bind the confirmed exchange order to the reserved intent after validating identity. Acceptance and fill are separate observations. A confirmed rejection or terminal zero-fill entry resolves the entry outcome, with release still subject to the checks below. |
| Exposure observed | Attribute exposure using verified entry and fill evidence together with trustworthy position data. Aggregate size, direction, and compatible-looking protection orders alone cannot establish ownership. External positions and orders require independent resolution by their manager. |
| Protection monitoring and expiry | Track intended protection, submitted orders, unresolved writes, and latest observed coverage separately. Normal expiry and unresolved expiry with operator handoff both retain the reservation. Release requires the cleanup evidence below. |
| Cleanup pending | Reconcile the remaining exposure and outstanding orders. Cancel only individually verified bot-owned orders within the lifecycle. Confirm cleanup from trustworthy exchange evidence, retaining ownership if cancellation or subsequent verification is uncertain. |

Release requires a resolved entry and protection lifecycle, explicit flatness of every applicable position leg, fresh and empty ordinary and algo open-order snapshots, and absence of an ownership conflict. Unresolved submissions and cancellation attempts keep the symbol blocked. A timeout, a flat observation by itself, or cancellation acknowledgement alone is insufficient. A later signal must pass fresh admission checks.

## Identity contract

Generate a stable entry ID in the application before submission. Send it as `newClientOrderId` and preserve it with the original intent and ownership key. Use it as `origClientOrderId` with the symbol when reconciling an ordinary entry whose exchange ID is unknown. Bind any exchange-assigned ID only after checking the returned symbol, applicable IDs, and other available intent evidence in the configured account and environment.

Use the account, exchange environment, symbol, order family, and the applicable ID for local order identity. Keep ordinary order IDs (`orderId`, `clientOrderId`) distinct from conditional/algo IDs (`algoId`, `clientAlgoId`). Treat a triggered algo order's `actualOrderId`, when supplied, as a link to the resulting ordinary order. Binance's ordinary query requires the symbol. The algo query documents lookup by `algoId` or `clientAlgoId` and returns the symbol. Keep the expected symbol in local identity and verify it in the response regardless of which fields an endpoint accepts.

Binance documents separate per-symbol sequences for `orderId` and `algoId`. The former numeric-only entry map could overwrite contexts when two symbols shared an order ID. The risk was found in local keying, with no observed exchange-side collision. Binance specifies client ID uniqueness among open orders. A client ID supports correlation and lookup without guaranteeing permanent idempotency or safe replay. [New Order](https://developers.binance.com/docs/derivatives/usds-margined-futures/trade/rest-api/New-Order) · [Query Order](https://developers.binance.com/docs/derivatives/usds-margined-futures/trade/rest-api/Query-Order) · [New Algo Order](https://developers.binance.com/docs/derivatives/usds-margined-futures/trade/rest-api/New-Algo-Order) · [Query Algo Order](https://developers.binance.com/docs/derivatives/usds-margined-futures/trade/rest-api/Query-Algo-Order)

## Implemented entry submission and reconciliation

For exact single-price and inclusive range signals, the worker sets one monotonic deadline immediately after symbol filter retrieval. It checks the deadline before fetching a mark, before accepting the response and throughout entry preparation. A qualifying mark never resets the clock. At `now >= deadline`, the worker stops preparing the entry, including in dry run. CMP has no such deadline.

Once the price qualifies, the worker checks [exchange metadata](../README.md#new-entry-eligibility) again before sizing. Refresh and validation count toward the original deadline. The worker binds the quantity to the snapshot used for eligibility and sizing. Dry-run success also requires that snapshot to remain current.

After acquiring the SDK request lock, the adapter asks the service to authorize each leverage change and market entry immediately before invoking the SDK. The service checks shutdown, the original deadline and the identity and age of the sizing snapshot under the same authorization lock, then releases that lock before exchange I/O. This check performs no SDK reads. If time runs out or the snapshot expires or is replaced before market-entry authorization, the service releases the unused reservation without recording an uncertain submission. It leaves any authorized leverage change in place. A request authorized before metadata expiry retains the usual acknowledgement and reconciliation handling.

The deadline limits local authorization only. It cannot cancel an authorized request or guarantee when the exchange will process it. A late acknowledgement starts the usual independent fill-confirmation window. An ambiguous response retains the original identity for reconciliation. Entry expiry leaves fill evidence and protection obligations intact. [Issue #41](https://github.com/shivpatel-dev/binance-futures-trading-system/issues/41)

- A service instance binds to one authenticated account and exchange environment. Under its per-symbol lock, it refreshes the position mode, checks explicit flatness for all applicable legs, and requires empty ordinary and algo open-order snapshots. It then reserves the symbol with the signal, formatted quantity, position side, and `bfts`-prefixed UUID used as `newClientOrderId` for the single ordinary market entry. Equal numeric IDs can coexist on different symbols.
- Failures before entry authorization, including failed leverage preparation or a denial at the shutdown boundary, release the unused entry reservation. The adapter checks authorization after taking the SDK request lock. At authorization the service records the entry intent as uncertain until response evidence resolves it. Documented definitive rejections on the entry endpoint resolve the submission as unfilled. Release then requires fresh flat and empty snapshots. Generic API errors, transport failures, invalid acknowledgements, and potentially post-submission programming failures retain the intent. Programming failures also surface through the runtime's existing error reporting.
- The monitor queries the original `symbol` and `origClientOrderId` after ambiguity. A valid entry observation must identify the same symbol and client ID, contain a positive numeric exchange ID and a consistent order status and quantities, and agree with the original direction, position side, market type, and requested quantity. The service binds the numeric ID to the same context and processes fills through the existing reconciliation path. Subsequent numeric queries also verify the original client ID and intent.
- The first client-ID lookup is eligible on the next monitor pass. Up to three monitor lookups are permitted, with at least five seconds after a failed lookup before the next one. Each lookup retains the adapter's existing bounded transient read retries. Missing or inconclusive responses, including order not found, leave the entry unresolved. Once the lookup budget is exhausted, the service alerts with the symbol and client ID and stops automatic client-ID lookups for that intent. The reservation remains blocked for operator reconciliation regardless of elapsed time or flat snapshots. The service never replays the entry mutation.
- A terminal zero-fill order and a reconciled filled entry retain their reservations until position and both order snapshots establish that the symbol is flat and clear. Eligible remaining protection orders can go through individually targeted cleanup. An unattributed order establishes an ownership conflict and prevents release even if it later disappears.

## Partial fills and cancellation reconciliation

- The service records cumulative executed quantity from validated entry acknowledgements, order queries, and cancellation responses. It keeps this evidence in the same reserved context as the worker hands off to the monitor. It rejects decreasing quantities and any change to an observed terminal status or its executed quantity. Missing, invalid, or mismatched responses leave the evidence intact.
- Under `ATTACH_AND_CANCEL`, a trustworthy query showing a partially filled entry permits cancellation of that specific ordinary order by symbol and exchange order ID. The cancellation response must match the original client ID and entry intent before contributing fill evidence. The service immediately queries the original order after the attempt, including after rejection, timeout, or an invalid response. A consistent terminal query is required to resolve the entry. A lagging nonterminal query after a terminal acknowledgement leaves the entry pending and prevents another cancellation.
- The service permits up to two cancellation attempts across the worker and monitor combined. A second attempt requires a fresh, consistent partial-fill query at least five seconds after the first attempt's follow-up query finishes. The immediate follow-up query can record more fills but cannot itself trigger another cancellation. Transport retries remain bounded for reads, with one request per cancellation attempt.
- `ORDER_LIFETIME_SEC` governs the worker's initial confirmation window. A nonterminal zero-fill entry remains pending when the window elapses. For a confirmed entry that still needs terminal fill information, the monitor permits up to six further reconciliation cycles with at least five seconds between cycles. If a client-ID lookup establishes the entry identity, that lookup can reconcile the fill immediately and the first subsequent numeric-ID cycle waits at least five seconds. Each cancellation's immediate follow-up query is part of its cycle.
- After the sixth unresolved cycle, the service alerts once with the symbol, entry IDs, last observed status and quantity, and cancellation attempt count. It stops automatic reads and cancellations for that unresolved entry, retaining its evidence and symbol reservation. Later websocket events cannot restart its budget. The separate three-lookup limit still applies to submissions with no confirmed exchange order ID.
- The service records a consistent terminal positive fill with a usable average before it attempts protection. It can use a validated cumulative quote to compute the average, or reuse a validated average for the same executed quantity. Recording the fill starts the single 600-second automatic repair window. Failed initial protection retains the confirmed fill and moves subsequent protection work to the protection monitor. [Monitoring expiry and operator handoff](PROTECTION_VERIFICATION.md#monitoring-expiry-and-operator-handoff)

When entry reconciliation escalates, use the logged symbol and client ID, and the exchange order ID when available, to inspect the intended account and environment. Reconcile that entry, both position legs where applicable, and both order families before authorizing further activity on the symbol. Unresolved partial fills can require operator intervention before protection is established. The runtime has no in-process override or replay for an escalated entry. If the process must restart, operators must reconcile unresolved symbols before resuming signal processing. Restart discards the reservation, fill evidence, and retry budgets.

Shutdown prevents new partial-entry cancellation attempts at the same SDK authorization boundary as entries. An already authorized cancellation can finish and keeps its immediate follow-up query. The final shutdown pass can use a due reconciliation cycle from the remaining budget, then logs any retained lifecycle for the operator. [Shutdown and operator handoff](../README.md#shutdown-and-operator-handoff)

## Exposure attribution and protection ownership

- Initial protection, monitor repair, and release use the entry's original position-side intent and verified terminal cumulative fill. Each decision refreshes the account position mode and validates the applicable position rows. One-way mode checks the sign of the `BOTH` amount. Hedge mode checks both legs, including the leg outside the entry intent.
- The first trustworthy same-side quantity may be anywhere from zero through the terminal cumulative fill. The service records that quantity as remaining exposure and lowers it with each trustworthy reduction, including a reduction to zero. The terminal fill stays intact. Exposure above the fill, exposure that rebounds after a reduction, opposite-side exposure, and a confirmed position-mode change each establish a conflict. Missing, malformed, contradictory, or unavailable snapshots defer the decision until a trustworthy read is available.
- Each protection submission records its own client identity and immutable intent within the entry lifecycle before the write. A validated acknowledgement or targeted client-ID query binds the exchange ID after checking the original intent. Ownership requires the open-order family and both IDs to match. An algo order's `actualOrderId` references an ordinary order without transferring ownership. An unattributed outstanding order or a tracked order whose side, position side, or type contradicts the protection intent blocks further ownership-dependent actions. [Protection order verification](PROTECTION_VERIFICATION.md)
- A quantity-based write uses the currently attributable exposure. A close-position stop can act on the full applicable position when triggered, so the service requires that the entire observed exposure on that leg be attributable. It rechecks mode, exposure, and open orders between take-profit and stop placement and before the existing quantity fallback on an explicit incompatible-parameter rejection. Unresolved writes and previously acknowledged orders retain the reservation until targeted reconciliation and fresh observations resolve their outcomes. Flat cleanup shares the existing budget for submission reconciliation, even after the repair window. A later cancellation has a separate budget. [New Algo Order](https://developers.binance.com/docs/derivatives/usds-margined-futures/trade/rest-api/New-Algo-Order)

## Ownership-scoped protection cleanup

- Under the existing symbol lock, the service requires a resolved entry, trustworthy position mode, explicit flatness, and trustworthy snapshots of both order families. Each target must match the current reservation's original protection intent, family, exchange ID, client ID, and cancellable status in the service's configured account and environment. Compatible orders, ID prefixes, and an algo's reference to a downstream ordinary order cannot establish ownership.
- The service records the attempt before the individual write and refreshes mode, position, and both order snapshots after targeted reconciliation. It uses those fresh observations before authorizing another cancellation or releasing the symbol. Reappearing exposure, an ownership conflict, or unavailable observations stop further writes. Cumulative exposure attribution and sticky conflict handling still apply.
- Each identity gets one automatic cancellation attempt and up to three targeted reads, including the immediate read. Unsuccessful cycles impose a five-second cooldown from completion. Acknowledgements and terminal evidence are separate. Completed cancellation evidence survives subsequent failures. The service alerts once after exhaustion and retains the reservation for operator reconciliation. [Endpoint and reconciliation details](PROTECTION_VERIFICATION.md#cleanup-of-owned-protection)
- A local lock serializes bot actions for the symbol. An external order manager can still act between exchange reads and a write. Ownership, cancellation progress, and budgets reside in the running process and are lost on restart.
- The service reports the first ownership conflict with the symbol, entry identity, and reason. It retains the reservation, entry evidence, acknowledged protection identities, and conflict despite later flat or apparently normal snapshots. Other symbols continue through their own lifecycles. The operator must reconcile positions and both order families in the intended account and environment before resuming activity for that symbol. There is no in-process conflict override. Restart discards the conflict along with the evidence, so reconcile before resuming signal processing after restart.

Protection verification checks both acknowledged order contracts and their coverage of current attributable exposure. Aggregate snapshots cannot establish the origin of every position unit or reveal external changes between observations. The per-symbol lock serializes local decisions while external account activity can still occur between reads, between a read and a write, or before a close-position stop triggers. [Protection order verification](PROTECTION_VERIFICATION.md)

## Representative decisions

| Situation | Decision under the policy |
| --- | --- |
| Unreserved symbol, explicitly flat in its position mode, with both order snapshots empty | Admit after reservation if the existing entry conditions are satisfied. |
| A different symbol already has a bot-owned trade | Evaluate this symbol independently. |
| A new long or short signal arrives while the same symbol is reserved | Reject either signal, including a signal for the unused hedge leg. |
| Existing exposure on either hedge leg, or a flat symbol with a manual conditional order | Block admission. Leave the existing exposure or order to its manager. |
| An order snapshot fails, or the previous entry response was lost and later reads show a flat position | Block admission until trustworthy reconciliation resolves the unknown state. |
| A verified fill of 5 is followed by a trustworthy position of 3 and later a position of 4 | Size eligible protection using 3. Retain a conflict and suppress further mutations once 4 is observed. |
| A visible stop matches a recorded pending client identity | Query that identity and require the original intent and fresh snapshots before verifying coverage. |
| A compatible-looking stop has no recorded submission identity | Retain the conflict and escalate for operator reconciliation. |
| A verified entry is terminal and flat, but an owned stop is still open | Retain ownership until verified cleanup. A fresh signal is eligible only after release and fresh admission checks. |

## External activity and restart limits

Manual traders, other bots, and other instances must leave bot-owned symbols alone in the same account and environment. Local synchronization only coordinates this process. Separate reads and an entry write are not atomic, and external activity can occur between them or during the lifecycle. On a detected conflict, retain any existing reservation, block new admissions and mutations whose ownership cannot be verified, and preserve evidence for reconciliation. Require operator intervention when the bot cannot safely establish ownership or resolve the conflict. Never automatically adopt or cancel a foreign order or adopt foreign exposure.

Current tracking is in memory, and process restart discards it. An empty local map after restart provides no evidence about prior orders, fills, protection, or ownership. Keep admission blocked wherever ownership remains unresolved and require operator reconciliation when exchange evidence cannot resolve it safely. Persistent restart recovery requires a separate design for durable intent, ownership evidence, and exchange reconciliation.

## Alternatives considered

- **Allow overlapping lifecycles for the same symbol.** Aggregate exposure makes attribution of fills, protection, and cleanup to individual lifecycles ambiguous under the current model.
- **Own each hedge leg independently.** This would require a separate ownership and cleanup contract for every action that can affect both legs or all orders on the symbol. It would also make admission depend on position mode.
- **Use a single account-wide reservation.** It would prevent independent trading on otherwise unrelated symbols without preventing external interference.

## Implications for follow-up work

Triggered downstream order reconciliation and persistent recovery require separate designs.

## Exchange snapshot references

- [Position Information V2](https://developers.binance.com/docs/derivatives/usds-margined-futures/trade/rest-api/Position-Information-V2)
- [Current All Open Orders](https://developers.binance.com/docs/derivatives/usds-margined-futures/trade/rest-api/Current-All-Open-Orders)
- [Current All Algo Open Orders](https://developers.binance.com/docs/derivatives/usds-margined-futures/trade/rest-api/Current-All-Algo-Open-Orders)
