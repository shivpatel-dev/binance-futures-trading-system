# Automated Binance Futures Trading System

An event-driven Python automation system integrating Telegram trading signals with Binance Futures. Repository: [shivpatel-dev/binance-futures-trading-system](https://github.com/shivpatel-dev/binance-futures-trading-system).

The system accepts LONG/SHORT signals, waits for the requested entry conditions, sizes a market order from configured margin and leverage, and calculates TP/SL from the actual filled average. It does not claim profitability.

## Architecture

```text
Telegram new/edited message
  -> message extraction / freshness / deduplication
  -> pure signal parser -> symbol and direction eligibility
  -> trading work admission -> trading service -> Binance exchange adapter
  -> market entry / filled-price protection / monitoring / flat cleanup
```

- `binance_bot/config.py`: one validated configuration object; no client construction.
- `models.py`: typed signals, sides, entry modes, positions, active orders.
- `signal_parser.py`: validates one complete setup without importing integrations.
- `exchange.py`: python-binance transport, retries, filters, positions, orders and websocket lifecycle.
- `trading.py`: entry decisions, fill reconciliation, protection verification and cleanup.
- `telegram.py`: one pipeline for new/edited messages; thread-safe notification dispatch.
- `admission.py`: readiness, per-symbol and global trading limits, and worker completion reporting.
- `app.py`: configuration, logging, clients, bounded trading worker pool, monitor and shutdown.
- `binance_futures_bot.py`: compatibility launcher only.

Imports start no clients, threads, logging files or network connections. Telegram uses asyncio, and worker threads handle blocking exchange work. A single monitor reconciles uncertain entries, checks protection during the ten-minute repair window, and checks tracked symbols for release. Targeted read-only reconciliation of unresolved protection can continue after that window. Shutdown stops workers, the monitor, websocket and clients while leaving positions and protection orders in place.

After each pass the monitor waits up to five seconds. Websocket events can wake it sooner. If a worker holds a symbol's lifecycle lock, the monitor skips that symbol for the rest of the pass and continues with other symbols. Repeated contention can delay checks beyond the polling interval. [Monitoring schedule and deferral](docs/PROTECTION_VERIFICATION.md#monitoring-schedule-and-deferral)

Trading workers and the protection monitor share one synchronous Binance SDK client through the exchange adapter. The adapter serializes each SDK request attempt through response parsing and serializes closing the HTTP session with those attempts. This keeps the existing client and connection pool under one owner. Separate clients could run requests in parallel but would require managing additional sessions and their shutdown. A slow SDK request can delay other synchronous requests, including monitor reads. The request lock is released before retry backoff and does not cover lifecycle waits, websocket work, or multi-request operations as a group.

The adapter checks the response symbol on symbol-scoped reads and mutations that echo it. Single-order queries and cancellations also check the requested order ID. New regular and conditional orders return an exchange-assigned `orderId` and `algoId`, respectively. Bulk cancellations return a success code without a symbol or order ID. A missing or mismatched mutation acknowledgement leaves the outcome unknown and does not trigger an immediate retry or the stop-order fallback.

The service reserves each symbol before a market entry and uses the original client order ID to reconcile ambiguous submissions. Fresh entry requires flat positions in the current position mode and empty ordinary and algo open-order snapshots. See the policy, implemented lifecycle, and escalation procedure in [Entry admission and position ownership](docs/ENTRY_OWNERSHIP.md).

## Safety modes

The defaults are `DRY_RUN=true` and `BINANCE_TESTNET=true`.

- **Dry run:** evaluates entry and sizing and reports hypothetical protection; all exchange mutations are blocked, including leverage, entry, protection and cancellation. Connected startup still reads Binance data and authenticates Telegram.
- **Testnet:** selects Binance Futures testnet endpoints. With dry run disabled, orders are submitted to testnet.
- **Live:** requires user-provided live credentials and explicitly disabling both safer defaults. Live trading is never a development verification method.

Position Risk V2 snapshots must contain exactly one `BOTH` row in one-way mode or one `LONG` and one `SHORT` row in hedge mode. Position amounts must be finite, with nonnegative `LONG` and nonpositive `SHORT` amounts in hedge mode. Cleanup requires explicit zero exposure. Duplicate, missing, malformed, or incompatible rows leave position state unknown and defer cleanup.

Entry reconciliation preserves the highest consistent cumulative fill observed in validated acknowledgements, cancellation responses, and queries. After attempting to cancel a partial fill, it immediately queries the original order even if the cancellation fails. A consistent terminal query and a usable fill price confirm the entry fill before the first protection attempt. The service retains the fill independently of the protection outcome.

Initial protection and monitor repair use the verified terminal entry fill and the latest attributable remaining exposure. The service attempts take-profit first and records each leg's submission outcome independently. A definitive take-profit rejection or a local pre-submission failure specific to take-profit can still allow a stop-loss write if fresh position mode, exposure, and both order snapshots establish trustworthy ownership, positive attributable exposure, and an absent stop. Each write records a stable client identity before submission. A bounded read-only lookup by client identity can recover lost acknowledgements within the original lifecycle and order family. Unresolved protection submissions and ownership conflicts block further protection changes and symbol release. Successful submission evidence is retained if the other leg fails, and overall protection requires fresh coverage verification of both legs. The service reports invalid remote data without including the payload. Local programming errors remain visible. [Protection order verification](docs/PROTECTION_VERIFICATION.md)

The fixed 600-second repair window starts when the terminal fill and its average price are confirmed. Placement, reconciliation, and websocket wakeups leave the original deadline in effect. At expiry, the service stops authorizing protection writes. Verified coverage at the latest observation leads to normal expiry and becomes historical. Unverified or unresolved coverage triggers one operator handoff alert with entry IDs, last-known exposure and per-leg coverage, and unresolved protection IDs. Bounded read-only reconciliation can still improve the evidence after expiry. Operators must reconcile the entry, positions, and both order families in the intended account and environment before resuming activity on an unresolved symbol. [Monitoring expiry and operator handoff](docs/PROTECTION_VERIFICATION.md#monitoring-expiry-and-operator-handoff)

Read retries are limited to transient transport/server/rate/time errors (three attempts, 0.6s then 1.2s backoff). Authentication, signature and programming errors are not retried. A second partial-fill cancellation requires fresh, consistent evidence that the entry is still partially filled. Unresolved submissions and confirmed entries have bounded monitor reconciliation. When a budget is exhausted, the service alerts the operator and retains the symbol reservation. [Reconciliation limits and escalation](docs/ENTRY_OWNERSHIP.md#partial-fills-and-cancellation-reconciliation)

## Setup

Python 3.10+ is required (verified on Python 3.12). From PowerShell:

```powershell
git clone https://github.com/shivpatel-dev/binance-futures-trading-system.git
cd binance-futures-trading-system
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
Copy-Item .env.example .env
# Edit .env privately; keep DRY_RUN=true and BINANCE_TESTNET=true.
.\.venv\Scripts\python.exe -m binance_bot.app --check-config
.\.venv\Scripts\python.exe -m binance_bot.app
```

On POSIX, use `python3 -m venv .venv`, `cp .env.example .env` and `.venv/bin/python` for subsequent commands. The compatibility launcher remains `python binance_futures_bot.py`.

`--check-config` validates without constructing clients or placing orders. Real connected startup needs Telegram user API ID/hash, phone, session and channel ID, plus Binance API key/secret; a Telegram bot token is not used. Placeholders validate format only and cannot authenticate. Configuration errors name settings without printing their values.

All supported variables are listed in `.env.example`. Key settings:

| Setting | Meaning |
| --- | --- |
| `TRADE_AMOUNT` | Margin in USDT; requested notional is margin multiplied by `DEFAULT_LEVERAGE` |
| `TPSL_PCT` | Fraction of filled average; `0.01` means 1% on each side |
| `ORDER_LIFETIME_SEC` | Time to authorize a single-price or range entry and, separately, the initial fill-confirmation window for any acknowledged entry |
| `PARTIAL_POLICY` | `ATTACH_AND_CANCEL` only; partial entries are canceled, re-read, then protected |
| `WORKING_TYPE` | `MARK_PRICE` or `CONTRACT_PRICE` for stop trigger |
| `WEBSOCKET_ENABLED` | Optional user-data wakeups outside dry-run. Set `false` for REST polling only. |
| `ALERT_ENABLED`, `ALERT_TARGET`, `VERBOSE_ALERTS` | Enable Telegram alerts, choose the ordinary recipient (`me`, username or numeric ID), and opt into extra decision messages |
| `PROBE_SYMBOLS` | Optional comma-separated symbols to inspect at startup |
| `LOG_LEVEL`, `LOG_FILE` | Local runtime logging; default `INFO`, `bot.log` |
| `DUMP_IGNORED`, `DUMP_IGNORED_TO_ME` | Local sampling and optional forwarding to Saved Messages. Both default to `false`. |

Minimum quantity/notional constraints may increase requested size, rounded upward to the quantity step. TP is a closing GTC limit; SL is a close-position stop-market with quantity fallback only for explicit incompatible-parameter rejection. Hedge orders omit unsupported `reduceOnly`. Signal-provided TP/SL values are parsed for compatibility, but the fixed configured percentage strategy determines actual protection.

### Ignored-message privacy

When the parser finds no complete signal, `DUMP_IGNORED=true` appends the full message in plaintext to `ignored_samples.log` in the working directory. This works even with alerts disabled. Restrict access to the file and its backups. Disabling sampling leaves existing copies in place.

Forwarding requires `DUMP_IGNORED=true`, `DUMP_IGNORED_TO_ME=true` and `ALERT_ENABLED=true`. After a successful file write, the application sends up to the first 3,000 characters as plain text with link previews disabled, exclusively to the authenticated Telegram account's Saved Messages (`me`). `ALERT_TARGET` cannot redirect the sample. If writing, scheduling or delivery fails, the application logs a warning without the sample or exception details and never retries through ordinary alerts.

With alerts and `VERBOSE_ALERTS` enabled, the ordinary recipient gets a separate generic notice that the message lacked a complete signal. That notice contains no message text.

## Startup readiness and polling-only operation

After Binance position-mode validation and any configured symbol probes, the runtime starts all four trading workers before opening signal admission. The workers and startup coordinator must reach the same readiness barrier within its five-second wait limit. Initialization runs off the event loop. A worker startup error or readiness timeout aborts startup, releases any waiting workers and joins the pool during teardown.

When dry run is disabled, admission also waits for the protection monitor's first polling pass. The initial pass may have no orders to reconcile. Messages handled before readiness are dropped before entering the deduplication cache. A later delivery goes through the usual freshness and deduplication rules. Failed validation or monitor initialization aborts startup. A fatal monitor exception or a monitor return before shutdown closes admission and initiates shutdown. The launcher exits with status 1 after teardown, including when the monitor fails during an ordinary disconnect or Ctrl+C. Ordinary disconnect and Ctrl+C exit successfully when shutdown completes without a fatal failure. Monitor failure logs include the exception type or unexpected exit reason. [Issue #31](https://github.com/shivpatel-dev/binance-futures-trading-system/issues/31)

REST polling starts independently of the optional user-data websocket. Disabling the websocket is logged as polling-only operation. A failed websocket startup is logged and triggers cleanup while polling continues. Cleanup cancels the SDK reader and keepalive tasks, bounds graceful websocket closure, and aborts the transport if graceful closure is interrupted. Async client session cleanup runs even if socket closure is cancelled. Reported websocket errors put the runtime in degraded operation. After a recoverable interruption, the next recognized user-data update is the evidence for logging resumed delivery. User-data updates only wake the existing monitor. Quiet streams provide no delivery evidence. If the SDK stream stops, the application continues polling until shutdown.

Dry run uses the same four workers for simulated execution. It skips the protection monitor and websocket, and exchange mutation guards stay in effect.

## New entry eligibility

Each adapter shares one [exchange information](https://developers.binance.com/docs/derivatives/usds-margined-futures/market-data/rest-api/Exchange-Information) snapshot across startup probes, message handling, trading workers and protection monitoring. It expires at exactly **60 seconds** of monotonic time from the start of the successful SDK read attempt. Cache hits and failures never extend that interval. Exchange changes can go undetected within the interval.

The first lookup on a cold or expired cache refreshes it on demand. Concurrent callers waiting for that read share its result or failure, including the usual bounded transport retries. There is no background refresh. The adapter checks the response structure and unique symbol identities before replacing the snapshot. A failed, malformed or already expired refresh cannot authorize work using stale data. Each symbol's rules are validated separately. A malformed record makes the next lookup for that symbol refresh the snapshot, while other valid records remain usable. A symbol missing from a fresh snapshot stays unavailable until refresh.

A startup probe checks only whether a symbol is listed. The message pipeline validates eligibility and sizing filters before requesting a trading slot. The worker independently validates them before waiting for a price and again when the price qualifies, including for CMP. It uses the same snapshot for sizing, dry-run success and authorization of each entry write. Expiry or replacement before authorization blocks the affected operation. A refresh consumes time on any running entry deadline. [Entry authorization](docs/ENTRY_OWNERSHIP.md#implemented-entry-submission-and-reconciliation)

Opening a position requires one unambiguous symbol record with status `TRADING` and a valid `orderTypes` list containing `MARKET`. The optional [`POSITION_RISK_CONTROL` filter](https://developers.binance.com/docs/derivatives/usds-margined-futures/common-definition) applies to the signal direction in both one-way and hedge modes, even when the order uses position side `BOTH`.

| `positionControlSide` | LONG entry | SHORT entry |
| --- | --- | --- |
| Filter absent or `NONE` | Allowed | Allowed |
| `LONG` | Blocked | Allowed |
| `SHORT` | Allowed | Blocked |
| `BOTH` | Blocked | Blocked |

All other entry checks still apply. A known restriction or unavailable symbol suppresses only that message revision. A failed lookup or invalid metadata, including duplicate symbol records, conflicting filters or unknown restrictions, blocks entry and leaves the revision eligible for redelivery.

New-entry restrictions apply only to opening exposure. A restriction or metadata failure supplies no evidence of a fill, a flat position or protection coverage. Position and order reads, reconciliation and cleanup continue under the existing [ownership rules](docs/ENTRY_OWNERSHIP.md). Placing or repairing [protection](docs/PROTECTION_VERIFICATION.md#placement-outcomes) requires current filters for each write, independently of new-entry eligibility.

## Trading work admission

After symbol validation, the runtime reserves one of four trading slots and the normalized symbol together. Each symbol can occupy only one slot, across both LONG and SHORT signals. The limit includes work being submitted, waiting to start, and running. For example, a BTC entry range wait leaves three slots for other symbols. A second BTC signal is rejected immediately. Four distinct range waits can still occupy all four workers.

The local log distinguishes a busy symbol, exhausted capacity, and admission closing during dispatch. Rejected signals do not wait for a slot or enter a retry queue. A rejection or failed executor submission leaves the same message revision eligible on a later delivery. The runtime never automatically replays rejected or canceled signals.

The executor receives only the four worker loops at startup. During operation, workers take reserved signals from a bounded list of pending calls. Pending and running calls share the same four slots. If handing off a signal fails, the runtime removes any pending call under the worker lock and releases the symbol and slot immediately. A worker that already took a call needs confirmation of successful dispatch before trading. A transient submission failure leaves all slots reusable without restarting the runtime.

Accepted dispatch means the runtime handed the task to the trading workers. Execution can still time out, fail, be canceled before it starts, or skip entry under the trading service's ownership checks. Each outcome frees the worker slot. The service can retain a symbol's trade lifecycle after the worker finishes. The four-task limit applies to trading work only. Telegram event handling and symbol lookup can still be delayed, and the shared SDK request lock can delay workers and the monitor.

## Shutdown and operator handoff

Shutdown closes signal admission and revokes authorization for leverage changes, new entries, entry cancellations, and protection cleanup cancellations. The exchange adapter checks authorization after acquiring the synchronous SDK request lock, immediately before invoking the SDK. A request that obtained authorization before shutdown may finish. Its identity and any validated response or execution evidence stay with the reserved lifecycle. A denied request never reaches the SDK or counts as an ambiguous submission. Shutdown cancels submitted trading work that has yet to start, logs each cancellation with its symbol, and wakes range and fill waits.

The runtime drains active workers, the polling monitor, and message processing that may still use REST. It then makes one final reconciliation pass over retained symbols while the REST session is available. The pass uses only currently eligible operations under the existing attempt limits, cooldowns, and 600-second protection repair deadline. It uses the original order identity and existing transient read retries. It starts no new entry or cancellation, waits for no cooldown, and can still attach or verify protection for an attributable terminal fill under the normal ownership, coverage, and deadline checks. Shutdown leaves open positions and protection orders in place. The runtime waits for dependent work and websocket cleanup before closing REST.

For each remaining reservation, the local log emits a `Shutdown operator handoff` record at critical level. Use the reported environment, symbol, position side, entry and protection identities, and last observed quantities and states to reconcile the configured account before resuming activity on that symbol. Monitor coverage ends even when the last observation verified both legs. A still-open or unresolved entry, including a partial fill without a confirmed terminal result, can require operator action. The pass is bounded by work and retry counts. Total exit time depends on active requests, SDK timeouts, and resource cleanup. Ownership, observations, and budgets are process-local and are lost on restart. [Issue #29](https://github.com/shivpatel-dev/binance-futures-trading-system/issues/29)

## Signals and preserved behavior

```text
Long Setup #PEOPLEUSDT Entry: 0.01-0.02 TP: 0.03 SL: 0.009
Short Setup: BTCUSDT | Entry: CMP | SL 111000 | TP 99000
Coin: #BNBUSDT Long Entry 1140–1165 SL 1110 TP 1180
Long Set-Up people/usdt Entry 0.01
```

Each message must contain exactly one direction, symbol and entry. Symbols and keywords use ASCII letters with case-insensitive matching. Fields may appear in any order, on one line or several. Separate fields with whitespace (including Unicode whitespace), `|` or `;`. Use whitespace or a colon between a price label and its value.

- **Direction** accepts `Long` or `Short`, optionally preceded by `Enter`. Setup spellings include `Setup`, `Set Up`, `Set-Up` and `Setp`.
- **Symbol** accepts an optional `Coin:` label and `#` prefix. The base contains at least two ASCII letters or digits. Join the base and quote directly or separate them with `/`, a hyphen or whitespace. Both `USD` and `USDT` normalize to `USDT`. Digit-leading names such as `1INCHUSDT` and `1000PEPEUSDT` need no special marker.
- **Digits-only bases** require an explicit symbol marker in every field order. Use `Coin: 123 USD`, `#123USDT`, `123/USD` or `123-USDT`. Bare forms such as `123USD` and `123 USDT` could be extra prices and are rejected before lookup. In `TP 110 123-USDT`, the target is `110` and the symbol is `123USDT`.
- **Entry** accepts `Entry`, `Entry Zone`, `Entry Range`, `Entries`, `Buy Between` or `Buy Range` followed by `CMP`, one price or two prices separated by `-`, `–` or `—`. Spaces around the dash are optional. Reversed endpoints are sorted. The alias `CMP` followed by a numeric value still specifies that price or range.
- **Prices** must be positive decimals with digits on both sides of any decimal point. Each price, including each range endpoint and target, may carry one attached `$` as a prefix or suffix. Both `$100,000.25` and `100,000.25$` are valid. Double markers such as `$100$`, signs, exponents, other suffixes and partial numbers are rejected.
- **Optional metadata** may appear in either order. Use `SL`, `Stop`, `Stop At`, `Stop Loss` or `Stop Loss At` for one price. Use `TP`, `Target`, `Take Profit` or their plurals for one price or a list. All targets must be valid. Only the first target and the stop are retained as metadata. Protection still uses the configured percentage and actual filled average.

Separate targets with whitespace, comma and space, or a hyphen as in `110-120` or `110 - 120`. A comma directly between integer digits denotes thousands grouping, so `110,120` is one price and `110, 120` is two. Compact lists such as `1.2,1.3` remain valid. Ambiguous grouping such as `1,00`, a signed-looking second target such as `110 -120` and numbered labels such as `TP1:` or `TP 1:` are rejected.

The parser rejects the whole message for an incomplete or repeated field, extra text outside the grammar, mixed setups (even for the same symbol), or standalone `cancel`, `canceled` or `cancelled`. It no longer extracts a price from `reentry 100`, `Entry-100`, `Entry - 100`, `Entry 100-`, `Entry 100 110` or `Entry 100-110-120`. A malformed TP or SL also invalidates the setup. Rejection occurs before symbol lookup or trading admission and follows the existing ignored-message diagnostic settings.

CMP proceeds directly to market-entry preparation without a price deadline. A single price requires an exact mark match. A range includes both endpoints.

For either numeric form, one monotonic `ORDER_LIFETIME_SEC` window starts immediately after the worker retrieves the symbol filters. The mark must qualify before the deadline. Waiting, quote retrieval, sizing, admission reads and SDK lock waits all count toward the same window. At or after the deadline, the service cannot report a successful hypothetical dry run or authorize a new leverage change or market entry.

Each write needs separate authorization. An authorized request can finish later, so leverage can change even if the entry times out. An acknowledged entry gets a fresh `ORDER_LIFETIME_SEC` window for initial fill confirmation. The 600-second protection repair window starts separately when the terminal fill and average price are confirmed. [Entry authorization and reconciliation](docs/ENTRY_OWNERSHIP.md#implemented-entry-submission-and-reconciliation)

## Message freshness and duplicate suppression

New and edited messages must have an original Telegram creation time between **300 seconds ago and 5 seconds in the future**, inclusive, according to the local wall clock. An edit never restarts the window. The pipeline rejects missing, malformed or non-finite creation times without substituting the current time.

The pipeline checks freshness before waiting for its lock, again after acquiring it (before deduplication and parsing), and once more after symbol validation immediately before requesting trading admission. A message that fails either early check skips parsing, symbol lookup and ignored-message diagnostics. If the final check fails, the pipeline removes only that delivery's provisional revision record. A later delivery must pass all checks again. Freshness enforcement ends when the pipeline requests admission.

Two in-memory caches use monotonic elapsed time, so wall-clock adjustments do not change retention.

- **Seen revision.** Originals use the chat ID, message ID and a fixed revision of zero. Edits use the same IDs, the edit timestamp (zero if absent) and a SHA-256 fingerprint of the exact message text. The cache stores no raw text, and diagnostics omit the fingerprint. An incomplete or malformed signal or an unavailable symbol suppresses only that revision for 3,600 seconds. A change in text or edit timestamp makes an edit eligible for validation immediately, even when the previous edit had no timestamp. A symbol lookup exception, busy symbol, full capacity, closed admission or failed handoff leaves the same revision eligible for later delivery.
- **Accepted message.** A separate 3,600-second interval starts immediately when admission returns `Admission.ACCEPTED`, after validation and worker handoff. The pipeline suppresses all originals and edits with the same chat and message IDs, even if the symbol or direction changes. Neither duplicate deliveries nor worker activity reset the interval. Suppression continues if execution fails, times out, is canceled or skips entry.

Each record expires at exactly 3,600 elapsed seconds. Restarting clears both caches. Neither expiry nor a restart extends the original freshness window.

## Tests

GitHub Actions runs the full pytest suite on Ubuntu with Python 3.12 for pull requests targeting `main`. The [Offline Python Regression Tests workflow](.github/workflows/python-tests.yml) installs dependencies from `requirements.txt` and fails if pytest returns a nonzero exit code. Before merging, confirm that the workflow succeeded for the pull request's latest head commit.

For local verification, install `requirements.txt` in your virtual environment and run the suite from the repository root. The tests use synthetic fixtures and mocked integrations, with no `.env` or connected application startup required.

```powershell
.\.venv\Scripts\python.exe -m pytest -q
```

Tests need no real Binance or Telegram credentials and block external socket connections (Windows asyncio's internal loopback socketpair is allowed). Coverage includes parser formats, configuration, Decimal precision/minimums, fake-exchange trading, API failure semantics, retry classification, dry-run write guards, deterministic edits/deduplication, notifications, import safety, and mocked startup/shutdown. A local dry-run message-to-trade flow is included. Tests never place external orders. The pinned python-binance version has upstream websocket deprecation warnings; these do not fail the suite.

## Historical deployment

An earlier version of the system was deployed on a Hetzner cloud server and exercised against a Binance Futures demo/test environment.

## Runtime data and limits

`.env`, environment variants, Telegram sessions, logs, virtual environments and test caches are ignored. `bot.log` is generated locally when the application starts; the previously tracked runtime log is removed. Raw ignored-message dumps are private and must not be published. No production credentials or session files are needed for tests.

Exchange acceptance, permissions and websocket delivery require separate connected verification. Reservations, lifecycle evidence, deadlines, and reconciliation budgets are process-local and are lost on restart. Reconcile unresolved symbols before resuming signal processing after a restart. Manual traders and other order managers must leave bot-owned symbols alone in the same account and exchange environment. Separate exchange reads and writes leave a window for external activity even while the bot holds the symbol lock.

Once the entry outcome is resolved and all applicable position legs are explicitly flat, cleanup can cancel an individually verified, active protection order from the reserved lifecycle. It uses the ordinary or algo endpoint for that identity and refreshes position mode, position, and both open-order snapshots before another cancellation. Unknown state, unresolved writes, and foreign or conflicting orders block cancellation. This cleanup can run after protection monitoring expires while the repair window stays closed.

Each order gets one automatic cancellation attempt and up to three targeted read cycles, starting immediately and waiting at least five seconds after an unsuccessful cycle. Cleanup keeps completed work when a later order is unresolved. Exhaustion alerts the operator once for that order and keeps the reservation. Release requires terminal reconciliation, fresh flat positions and empty ordinary and algo snapshots, and no unresolved submission, cancellation, or ownership conflict. Later signals go through fresh admission checks. [Ownership contract](docs/ENTRY_OWNERSHIP.md) · [Protection verification](docs/PROTECTION_VERIFICATION.md)
