# Entry admission and position ownership

Approved architecture decision for future implementation. [Issue #9](https://github.com/shivpatel-dev/binance-futures-trading-system/issues/9)

## Context and current behavior

Exchange positions report aggregate exposure for a symbol and position side. Overlapping entries, an ambiguous submission, or another order manager can make it unclear which activity caused that exposure and which orders belong to a trade. A consistent ownership contract is needed before admission, reconciliation, protection, and cleanup can use the same lifecycle boundaries.

Today, `TradingService` serializes work per symbol within the process and skips a new signal when a tracked same-symbol context still awaits fill confirmation. It creates an in-memory context after the adapter returns a valid entry acknowledgement, keys that context by numeric `orderId`, and can admit a later signal once the earlier context records a fill. It does not require flat positions and empty open-order snapshots before submission. Current protection checks match order attributes, and flat cleanup uses symbol-wide cancellation for ordinary and algo orders. [Trading service](../binance_bot/trading.py) · [Exchange adapter](../binance_bot/exchange.py)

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
| Protection pending or verified | Track intended protection, submitted orders, unresolved writes, and verified coverage separately. Order presence alone cannot establish adequate protection. Retain ownership while exposure or protection reconciliation is unresolved. |
| Cleanup pending | Reconcile the remaining exposure and outstanding orders. Cancel only individually verified bot-owned orders within the lifecycle. Confirm cleanup from trustworthy exchange evidence, retaining ownership if cancellation or subsequent verification is uncertain. |

Release only when trustworthy reconciliation establishes that there is no unresolved entry, no remaining owned exposure, and no outstanding owned order in either order family. Unresolved reconciliation or conflicting ownership keeps the symbol blocked. A timeout, a flat observation by itself, or cancellation acknowledgement alone is insufficient. A later signal must pass fresh admission checks.

## Identity contract

Generate a stable entry ID in the application before submission. Send it as `newClientOrderId` and preserve it with the original intent and ownership key. Use it as `origClientOrderId` with the symbol when reconciling an ordinary entry whose exchange ID is unknown. Bind any exchange-assigned ID only after checking the returned symbol, applicable IDs, and other available intent evidence in the configured account and environment.

Use the account, exchange environment, symbol, order family, and the applicable ID for local order identity. Keep ordinary order IDs (`orderId`, `clientOrderId`) distinct from conditional/algo IDs (`algoId`, `clientAlgoId`). Treat a triggered algo order's `actualOrderId`, when supplied, as a link to the resulting ordinary order. Binance's ordinary query requires the symbol. The algo query documents lookup by `algoId` or `clientAlgoId` and returns the symbol. Keep the expected symbol in local identity and verify it in the response regardless of which fields an endpoint accepts.

Binance documents separate per-symbol sequences for `orderId` and `algoId`. H01 identifies a local keying risk: equal numeric IDs from different symbols could overwrite contexts in the current `_active` map. H01 provides no evidence of an observed exchange-side collision. Binance specifies client ID uniqueness among open orders. A client ID supports correlation and lookup without guaranteeing permanent idempotency or safe replay. [New Order](https://developers.binance.com/docs/derivatives/usds-margined-futures/trade/rest-api/New-Order) · [Query Order](https://developers.binance.com/docs/derivatives/usds-margined-futures/trade/rest-api/Query-Order) · [New Algo Order](https://developers.binance.com/docs/derivatives/usds-margined-futures/trade/rest-api/New-Algo-Order) · [Query Algo Order](https://developers.binance.com/docs/derivatives/usds-margined-futures/trade/rest-api/Query-Algo-Order)

## Representative decisions

| Situation | Decision under the policy |
| --- | --- |
| Unreserved symbol, explicitly flat in its position mode, with both order snapshots empty | Admit after reservation if the existing entry conditions are satisfied. |
| A different symbol already has a bot-owned trade | Evaluate this symbol independently. |
| A new long or short signal arrives while the same symbol is reserved | Reject either signal, including a signal for the unused hedge leg. |
| Existing exposure on either hedge leg, or a flat symbol with a manual conditional order | Block admission. Leave the existing exposure or order to its manager. |
| An order snapshot fails, or the previous entry response was lost and later reads show a flat position | Block admission until trustworthy reconciliation resolves the unknown state. |
| A verified entry is terminal and flat, but an owned stop is still open | Retain ownership until verified cleanup. A fresh signal is eligible only after release and fresh admission checks. |

## External activity and restart limits

Manual traders, other bots, and other instances must leave bot-owned symbols alone in the same account and environment. Local synchronization only coordinates this process. Separate reads and an entry write are not atomic, and external activity can occur between them or during the lifecycle. On a detected conflict, retain any existing reservation, block new admissions and mutations whose ownership cannot be verified, and preserve evidence for reconciliation. Require operator intervention when the bot cannot safely establish ownership or resolve the conflict. Never automatically adopt or cancel a foreign order or adopt foreign exposure.

Current tracking is in memory, and process restart discards it. An empty local map after restart provides no evidence about prior orders, fills, protection, or ownership. Keep admission blocked wherever ownership remains unresolved and require operator reconciliation when exchange evidence cannot resolve it safely. Persistent restart recovery requires a separate design for durable intent, ownership evidence, and exchange reconciliation.

## Alternatives considered

- **Allow overlapping lifecycles for the same symbol.** Aggregate exposure makes attribution of fills, protection, and cleanup to individual lifecycles ambiguous under the current model.
- **Own each hedge leg independently.** This would require a separate ownership and cleanup contract for every action that can affect both legs or all orders on the symbol. It would also make admission depend on position mode.
- **Use a single account-wide reservation.** It would prevent independent trading on otherwise unrelated symbols without preventing external interference.

## Implications for follow-up work

E.2, E.3, and E.4 must share the same symbol reservation and identity contract across entry admission, ambiguous submission, and partial-fill cancellation reconciliation. Establish the reservation before mutation. Preserve the original identity and retain the reservation for ambiguous submissions. Reconcile partial fills through cancellation and verify the final status and cumulative fill before treating the remaining entry quantity as resolved.

Subsequent protection work must verify owned orders and their coverage against the attributed exposure. Subsequent cleanup must act only on verified owned orders in the correct order family and enforce the release conditions above. This decision specifies the boundaries for those changes and for future persistent recovery.

## Exchange snapshot references

- [Position Information V2](https://developers.binance.com/docs/derivatives/usds-margined-futures/trade/rest-api/Position-Information-V2)
- [Current All Open Orders](https://developers.binance.com/docs/derivatives/usds-margined-futures/trade/rest-api/Current-All-Open-Orders)
- [Current All Algo Open Orders](https://developers.binance.com/docs/derivatives/usds-margined-futures/trade/rest-api/Current-All-Algo-Open-Orders)
