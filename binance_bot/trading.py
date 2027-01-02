"""Trading decisions and lifecycle, independent of Binance and Telegram clients."""
from decimal import Decimal
import logging
import threading
import time
from uuid import uuid4

from .exchange import (
    ExchangeError, MutationPrevented, OrderRejected, TERMINAL_ORDER_STATUSES, algo_trigger_evidence,
    protection_observation, remaining_quantity, stop_loss_covers, take_profit_covers,
)
from .models import (
    ActiveOrder, EntryIntent, EntryMode, EntryState, ProtectionCancellation, ProtectionCancellationState,
    ProtectionMonitoringState, ProtectionPlacementOutcome, ProtectionState, ProtectionSubmission,
    ProtectionSubmissionState, Side,
)

log = logging.getLogger(__name__)
_ENTRY_LOOKUP_ATTEMPTS = 3
_ENTRY_LOOKUP_INTERVAL = 5
_ENTRY_RECONCILE_ATTEMPTS = 6
_ENTRY_RECONCILE_INTERVAL = 5
_ENTRY_CANCEL_ATTEMPTS = 2
_ENTRY_CANCEL_INTERVAL = 5
_PROTECTION_LOOKUP_ATTEMPTS = 3
_PROTECTION_LOOKUP_INTERVAL = 5
_PROTECTION_CANCEL_LOOKUPS = 3
_PROTECTION_CANCEL_INTERVAL = 5
_PROTECTION_REPAIR_SECONDS = 600
_UNKNOWN_PROTECTION = (ProtectionState.UNKNOWN, ProtectionState.UNKNOWN)


class _EntrySkipped(Exception):
    """Local deadline or metadata check prevented entry before submission."""


def protection_prices(average: Decimal, side: Side, percent: Decimal):
    distance = percent if side == Side.LONG else -percent
    return average * (1 + distance), average * (1 - distance)


class TradingService:
    def __init__(self, config, exchange, notify=lambda message: None, *, clock=time.monotonic, wait=None):
        self.config = config
        self.exchange = exchange
        self.notify = notify
        self.clock = clock
        self.stop = threading.Event()
        self.wait = wait or self.stop.wait
        self.wake = threading.Event()
        self._mutation_boundary = threading.Lock()
        self._shutdown_reconciled = False
        self._lock = threading.RLock()
        self._symbol_locks = {}
        # This service uses one exchange client bound to one account and environment.
        # Within that scope each symbol has at most one ordinary entry lifecycle.
        self._active = {}

    def _symbol_lock(self, symbol):
        with self._lock:
            return self._symbol_locks.setdefault(symbol, threading.RLock())

    def alert(self, message):
        log.info(message)
        try:
            self.notify(message)
        except Exception:
            log.warning("Notification delivery unavailable")

    def execute(self, signal):
        with self._symbol_lock(signal.symbol):
            try:
                return self._execute(signal)
            except _EntrySkipped as error:
                # Report only after releasing the SDK lock and any unused reservation.
                self.alert(f"[{signal.symbol}] {error}")
                return None

    def _check_entry_deadline(self, deadline, *, waiting=False):
        if deadline is not None and self.clock() >= deadline:
            raise _EntrySkipped("Entry range timed out" if waiting else "Entry timed out before submission")

    def _check_entry_metadata(self, generation, deadline):
        if not self.exchange.metadata_current(generation):
            raise _EntrySkipped("Exchange metadata no longer current; entry skipped")
        # Waiting for the metadata lock consumes the original entry window.
        self._check_entry_deadline(deadline)

    def _authorize_mutation(self, record_intent=None, *, entry_deadline=None, generation=None):
        # Called with the SDK request lock held. Never hold this lock across I/O.
        with self._mutation_boundary:
            if self.stop.is_set():
                return False
            self._check_entry_deadline(entry_deadline)
            if generation is not None:
                self._check_entry_metadata(generation, entry_deadline)
            if record_intent is not None:
                record_intent()
            return True

    def _entry_rules(self, signal):
        try:
            rules = self.exchange.entry_rules(signal)
        except ExchangeError:
            raise _EntrySkipped("Entry eligibility unknown; entry skipped") from None
        if rules is None:
            raise _EntrySkipped("Ineligible for new entry; entry skipped")
        return rules

    def _execute(self, signal):
        if self.stop.is_set():
            return None
        with self._lock:
            owned = signal.symbol in self._active
        if owned:
            self.alert(f"[{signal.symbol}] Symbol already reserved; entry skipped")
            return None
        self._entry_rules(signal)
        entry_deadline = None
        if signal.mode != EntryMode.CMP:
            entry_deadline = self.clock() + self.config.order_lifetime_sec
        next_wait_alert = None
        while not self.stop.is_set():
            self._check_entry_deadline(entry_deadline, waiting=True)
            mark = self.exchange.mark_price(signal.symbol)
            self._check_entry_deadline(entry_deadline, waiting=True)
            if signal.mode == EntryMode.CMP or signal.bounds[0] <= mark <= signal.bounds[1]:
                break
            if self.config.verbose_alerts:
                now = self.clock()
                if next_wait_alert is None or now >= next_wait_alert:
                    self.alert(f"[{signal.symbol}] Waiting for entry range")
                    next_wait_alert = now + 30
            self.wait(1)
        else:
            return None
        # A qualifying quote can arrive after the original rules have expired.
        # Bind all sizing and both authorizations to this one generation.
        filters, generation = self._entry_rules(signal)
        self._check_entry_deadline(entry_deadline)
        price = Decimal(filters.price(mark))
        quantity = filters.size(self.config.trade_amount * self.config.default_leverage, price)
        self._check_entry_deadline(entry_deadline)
        if self.config.dry_run:
            tp, sl = protection_prices(price, signal.side, self.config.tpsl_pct)
            message = (f"[{signal.symbol}] DRY_RUN MARKET qty={quantity} near {price}; "
                       f"TP={filters.price(tp)} SL={filters.price(sl)}")
            self._check_entry_deadline(entry_deadline)
            self._check_entry_metadata(generation, entry_deadline)
            self.alert(message)
            return tp, sl
        if self.stop.is_set():
            return None
        try:
            dual = self.exchange.dual_side(refresh=True)
            self._check_entry_deadline(entry_deadline)
            position = self.exchange.position(signal.symbol, dual=dual)
            self._check_entry_deadline(entry_deadline)
            blocked = not position.flat or bool(self.exchange.open_orders(signal.symbol))
            self._check_entry_deadline(entry_deadline)
            if blocked:
                self.alert(f"[{signal.symbol}] Existing exposure or open orders; entry skipped")
                return None
        except ExchangeError:
            self.alert(f"[{signal.symbol}] Admission snapshots unavailable; entry skipped")
            return None
        if self.stop.is_set():
            return None
        intent = EntryIntent(signal, f"bfts{uuid4().hex}", filters.quantity(quantity),
                             signal.side.value if dual else "BOTH")
        self._check_entry_deadline(entry_deadline)
        context = ActiveOrder(signal, None, intent=intent, entry_state=EntryState.RESERVED)
        with self._lock:
            self._active[signal.symbol] = context

        def record_submission():
            context.entry_state = EntryState.UNCERTAIN

        try:
            self.exchange.leverage(
                signal.symbol, self.config.default_leverage,
                authorize=lambda: self._authorize_mutation(entry_deadline=entry_deadline, generation=generation),
            )
            if self.stop.is_set():
                return None
            self._check_entry_deadline(entry_deadline)
            try:
                result = self.exchange.entry(
                    intent, authorize=lambda: self._authorize_mutation(
                        record_submission, entry_deadline=entry_deadline, generation=generation),
                )
                self._confirm_entry(context, result)
            except OrderRejected:
                context.entry_state = EntryState.NO_FILL
                self.alert(f"[{signal.symbol}] Entry {intent.client_order_id} rejected")
                self._try_cleanup(signal.symbol)
                return None
            except ExchangeError:
                if context.entry_state == EntryState.RESERVED:
                    raise
                return context
        except MutationPrevented:
            return None
        finally:
            if context.entry_state == EntryState.RESERVED:
                with self._lock:
                    del self._active[signal.symbol]
            elif context.entry_state == EntryState.UNCERTAIN:
                self.alert(f"[{signal.symbol}] Entry {intent.client_order_id} submission uncertain; reservation retained")
                self.wake.set()

        confirmation_deadline = self.clock() + self.config.order_lifetime_sec
        while not self.stop.is_set() and self.clock() < confirmation_deadline:
            try:
                if self.reconcile(context):
                    if context.entry_state == EntryState.NO_FILL:
                        self._try_cleanup(signal.symbol)
                    return context
            except ExchangeError:
                self.alert(f"[{signal.symbol}] Entry query unavailable; retaining order context")
            self.wait(1)
        # The runtime monitor retains unresolved orders rather than losing a late fill.
        self.alert(f"[{signal.symbol}] Entry confirmation pending; reservation retained")
        return context

    def _confirm_entry(self, context, order):
        self._observe_entry(context, order)
        context.order_id = order["orderId"]
        context.entry_state = EntryState.CONFIRMED

    def _reconcile_uncertain_entry(self, context):
        if context.lookup_attempts >= _ENTRY_LOOKUP_ATTEMPTS or self.clock() < context.next_lookup_at:
            return
        context.lookup_attempts += 1
        try:
            order = self.exchange.entry_order(context.intent)
        except ExchangeError:
            context.next_lookup_at = self.clock() + _ENTRY_LOOKUP_INTERVAL
            if context.lookup_attempts == _ENTRY_LOOKUP_ATTEMPTS:
                self.alert(f"[{context.signal.symbol}] Entry {context.intent.client_order_id} still unresolved; "
                           "automatic lookups exhausted, operator reconciliation required")
            return
        self._confirm_entry(context, order)
        try:
            self._reconcile_queried_entry(context, order["status"])
        finally:
            context.next_reconcile_at = self.clock() + _ENTRY_RECONCILE_INTERVAL

    def reconcile(self, context):
        """One serialized fill path for polling and websocket-triggered reconciliation."""
        symbol = context.signal.symbol
        with self._symbol_lock(symbol):
            if context.entry_state == EntryState.NO_FILL or context.filled > 0:
                return True
            if context.entry_state != EntryState.CONFIRMED:
                return False
            return self._reconcile_queried_entry(context, self._read_entry(context))

    def _observe_entry(self, context, order):
        quantity = Decimal(str(order["executedQty"]))
        status = order["status"]
        if quantity < context.observed_quantity:
            raise ExchangeError("Order: cumulative executed quantity decreased")
        if context.observed_status in TERMINAL_ORDER_STATUSES and (
            status != context.observed_status or quantity != context.observed_quantity
        ):
            raise ExchangeError("Order: conflicting terminal observation")

        average = Decimal(str(order.get("avgPrice", "0")))
        if quantity > 0 and average == 0:
            average = Decimal(str(order.get("cumQuote", "0"))) / quantity
        # An average from an earlier quantity cannot price additional fills.
        if quantity > context.observed_quantity or average > 0:
            context.observed_average = average
        context.observed_quantity = quantity
        context.observed_status = status
        return status

    def _read_entry(self, context):
        order = self.exchange.order(context.signal.symbol, context.order_id, intent=context.intent)
        return self._observe_entry(context, order)

    def _cancel_partial_entry(self, context):
        symbol = context.signal.symbol
        authorized = False
        query_error = None

        def record_attempt():
            nonlocal authorized
            context.cancel_attempts += 1
            authorized = True

        try:
            order = self.exchange.cancel_order(symbol, context.order_id, intent=context.intent,
                                               authorize=lambda: self._authorize_mutation(record_attempt))
            self._observe_entry(context, order)
        except MutationPrevented:
            return context.observed_status
        except ExchangeError:
            if not authorized:
                raise
            self.alert(f"[{symbol}] Entry cancellation unconfirmed; querying the original order")
        finally:
            # Re-read even if the write raises. Preserve an unexpected write
            # exception if the follow-up read also fails with an exchange error.
            if authorized:
                try:
                    status = self._read_entry(context)
                except ExchangeError as error:
                    query_error = error
                finally:
                    context.next_cancel_at = self.clock() + _ENTRY_CANCEL_INTERVAL
        if query_error is not None:
            raise query_error
        return status

    def _reconcile_queried_entry(self, context, status):
        if (status == "PARTIALLY_FILLED" and context.intent is not None and not self.config.dry_run
                and not self.stop.is_set()
                and context.cancel_attempts < _ENTRY_CANCEL_ATTEMPTS and self.clock() >= context.next_cancel_at):
            status = self._cancel_partial_entry(context)
        if status not in TERMINAL_ORDER_STATUSES:
            return False
        if context.observed_quantity == 0:
            context.entry_state = EntryState.NO_FILL
            self.alert(f"[{context.signal.symbol}] Entry {status}, no fill")
            return True
        average = context.observed_average
        if not average.is_finite() or average <= 0:
            raise ExchangeError("Filled average is unavailable; refusing mark-price substitution")
        context.average = average
        context.filled = context.observed_quantity
        context.protection_until = self.clock() + _PROTECTION_REPAIR_SECONDS
        self.alert(f"[{context.signal.symbol}] Filled qty={context.filled} average={context.average}")
        try:
            self.ensure_protection(context)
        except ExchangeError:
            self.alert(f"[{context.signal.symbol}] Initial protection unavailable; confirmed fill retained")
        return True

    def _monitor_pending_entry(self, context):
        if context.reconcile_attempts >= _ENTRY_RECONCILE_ATTEMPTS or self.clock() < context.next_reconcile_at:
            return
        context.reconcile_attempts += 1
        try:
            self.reconcile(context)
        finally:
            context.next_reconcile_at = self.clock() + _ENTRY_RECONCILE_INTERVAL
            if (context.reconcile_attempts == _ENTRY_RECONCILE_ATTEMPTS
                    and context.entry_state == EntryState.CONFIRMED and not context.terminal_fill_ready):
                client_id = context.intent.client_order_id if context.intent is not None else "unknown"
                self.alert(f"[{context.signal.symbol}] Entry {client_id} orderId={context.order_id} unresolved "
                           f"(last status={context.observed_status}, executed qty={context.observed_quantity}, "
                           f"cancellation attempts={context.cancel_attempts}); automatic entry reconciliation "
                           "exhausted, operator reconciliation required")

    def cleanup_if_flat(self, symbol):
        if self.config.dry_run:
            return False
        with self._symbol_lock(symbol):
            with self._lock:
                context = self._active.get(symbol)
            if context is None or context.intent is None:
                return False
            if (context.entry_state is not EntryState.NO_FILL
                    and not (context.entry_state is EntryState.CONFIRMED and context.terminal_fill_ready)):
                return False
            self._expire_protection_monitoring(context)
            try:
                snapshot = self._ownership_snapshot(context, reconcile=True, flat_only=True)
                while snapshot is not None and snapshot[0] == 0:
                    _, orders, states = snapshot
                    if ProtectionState.UNKNOWN in states:
                        return False
                    if not orders:
                        with self._lock:
                            del self._active[symbol]
                        return True
                    target = self._cleanup_target(context, orders)
                    if target is None or self.stop.is_set():
                        return False
                    snapshot = self._cancel_protection(context, target)
                return False
            finally:
                self._expire_protection_monitoring(context)

    def _cleanup_target(self, context, orders):
        # A coverage check can accept an inadequate order as owned. A
        # cancellation requires every outstanding row to match its intent.
        for row in orders:
            identity = row["identity"]
            submission = context.protection_submissions[identity.client_id]
            try:
                visible = protection_observation(row, submission.intent, "Cleanup open order")
            except ExchangeError:
                self._record_ownership_conflict(context,
                                                f"{identity.family} order {identity.order_id} contradicts protection intent")
                return None
            if (submission.cancellation is not None or visible.identity != submission.observation.identity
                    or visible.status not in ("NEW", "PARTIALLY_FILLED") or visible.triggered):
                return None
        return context.protection_submissions[orders[0]["identity"].client_id]

    def _cancel_protection(self, context, submission):
        identity = submission.observation.identity
        cancellation = ProtectionCancellation()
        snapshot = None

        def record_attempt():
            cancellation.next_lookup_at = self.clock()
            submission.cancellation = cancellation

        try:
            response = self.exchange.cancel_protection(submission.intent, identity,
                                                       authorize=lambda: self._authorize_mutation(record_attempt))
            submission.trigger_observed |= response.triggered
            observation = response.ordinary_observation
            if observation is not None:
                if response.acknowledged:
                    self._retain_protection_execution(submission, observation.executed)
                else:
                    self._observe_protection(context, submission, observation)
            cancellation.acknowledged = response.acknowledged
        except MutationPrevented:
            return None
        except ExchangeError:
            if submission.cancellation is not cancellation:
                raise
        finally:
            if submission.cancellation is cancellation:
                cancellation.state = ProtectionCancellationState.UNRESOLVED
                if not cancellation.acknowledged:
                    self.alert(f"[{context.signal.symbol}] Protection {identity.family} {identity.client_id} "
                               "cancellation unconfirmed; querying the original order")
                # Even a programming error can follow a completed write. Query
                # immediately, and let unexpected errors reach runtime reporting.
                try:
                    snapshot = self._ownership_snapshot(context, reconcile=True, flat_only=True)
                except ExchangeError:
                    self.alert(f"[{context.signal.symbol}] Cleanup deferred: exchange state unavailable")
        return snapshot

    def _query_cancellation(self, context, submission):
        observation = self.exchange.protection_order(submission.intent)
        self._observe_protection(context, submission, observation)
        cancellation = submission.cancellation
        if (cancellation.acknowledged and submission.intent.family == "ordinary"
                and observation.terminal and observation.status != "CANCELED"):
            raise ExchangeError("Terminal order status contradicts ordinary cancellation acknowledgement")

    def _finish_cancellation_cycle(self, context, submission):
        cancellation = submission.cancellation
        if cancellation.state is ProtectionCancellationState.RESOLVED:
            return
        cancellation.next_lookup_at = self.clock() + _PROTECTION_CANCEL_INTERVAL
        if cancellation.lookup_attempts == _PROTECTION_CANCEL_LOOKUPS:
            cancellation.state = ProtectionCancellationState.OPERATOR_REQUIRED
            identity = submission.observation.identity
            self.alert(f"[{context.signal.symbol}] Protection {identity.family} {identity.client_id} "
                       f"exchange ID={identity.order_id} cancellation unresolved; "
                       "automatic cancellation reconciliation exhausted, operator reconciliation required")

    def _try_cleanup(self, symbol):
        try:
            self.cleanup_if_flat(symbol)
        except ExchangeError:
            self.alert(f"[{symbol}] Cleanup deferred: exchange state unavailable")

    def _record_ownership_conflict(self, context, reason):
        if context.ownership_conflict is None:
            context.ownership_conflict = reason
            self.alert(f"[{context.signal.symbol}] Ownership conflict for entry {context.intent.client_order_id} "
                       f"orderId={context.order_id}: {reason}; reservation retained, operator reconciliation required")

    def _attributable_quantity(self, context):
        if context.ownership_conflict is not None:
            return None
        symbol = context.signal.symbol
        dual = self.exchange.dual_side(refresh=True)
        if dual != (context.intent.position_side != "BOTH"):
            self._record_ownership_conflict(context, "position mode differs from entry intent")
            return None
        position = self.exchange.position(symbol, dual=dual)
        quantity = position.quantity(context.signal.side)
        opposite = position.short if context.signal.side == Side.LONG else position.long
        if opposite > 0:
            self._record_ownership_conflict(context, "unexpected opposite-side exposure")
            return None
        if quantity > context.observed_quantity:
            self._record_ownership_conflict(context, "exposure exceeds verified entry fill")
            return None
        if context.remaining_exposure is not None and quantity > context.remaining_exposure:
            self._record_ownership_conflict(context, "exposure increased after an observed reduction")
            return None
        context.remaining_exposure = quantity
        return quantity

    def _owned_open_orders(self, context, *, cleanup=False):
        orders = self.exchange.open_orders(context.signal.symbol)
        close_side = "SELL" if context.intent.side == "BUY" else "BUY"
        for order in orders:
            identity = order["identity"]
            submission = context.protection_submissions.get(identity.client_id)
            if (submission is None or submission.intent.family != identity.family
                    or submission.state in (ProtectionSubmissionState.REJECTED, ProtectionSubmissionState.TERMINAL)):
                self._record_ownership_conflict(context, f"unattributed {identity.family} order {identity.order_id}")
                return None
            if submission.observation is None or submission.observation.identity != identity:
                if cleanup and submission.observation is not None:
                    self._record_ownership_conflict(context,
                                                    f"contradictory {identity.family} order identity {identity.order_id}")
                    return None
                # A matching pending client ID needs a targeted query before
                # this row can be attributed or used as protection evidence.
                submission.state = ProtectionSubmissionState.UNRESOLVED
                submission.needs_query = True
                continue
            expected_type = "LIMIT" if identity.family == "ordinary" else "STOP_MARKET"
            if (order["side"] != close_side or order["positionSide"] != context.intent.position_side
                    or order["type"] != expected_type):
                submission.state = ProtectionSubmissionState.UNRESOLVED
                submission.needs_query = True
                self._record_ownership_conflict(context, f"{identity.family} order {identity.order_id} contradicts protection intent")
                return None
        return orders

    def _register_protection(self, context, intent):
        if intent.client_id in context.protection_submissions or intent.client_id == context.intent.client_order_id:
            raise RuntimeError("Reused protection client identity")
        submission = ProtectionSubmission(intent)
        context.protection_submissions[intent.client_id] = submission
        return submission

    @staticmethod
    def _retain_protection_execution(submission, executed):
        if executed < submission.executed:
            raise ExchangeError("Protection cumulative execution decreased")
        submission.executed = executed

    def _observe_protection(self, context, submission, observation):
        identity = observation.identity
        known = context.protection_identities.get((identity.family, identity.order_id))
        if ((known is not None and known != identity)
                or (identity.family == "ordinary" and identity.order_id == context.order_id)):
            self._record_ownership_conflict(context, f"reused {identity.family} order identity {identity.order_id}")
            raise ExchangeError("Conflicting protection order identity")
        prior = submission.observation
        if prior is not None and prior.identity != identity:
            raise ExchangeError("Contradictory protection order identity")
        submission.trigger_observed |= observation.triggered
        # Validated execution evidence survives a contradictory terminal outcome.
        self._retain_protection_execution(submission, observation.executed)
        if prior is not None and prior.terminal and prior != observation:
            raise ExchangeError("Contradictory protection observation")
        submission.observation = observation
        submission.needs_query = False

    def _ownership_snapshot(self, context, *, reconcile=False, flat_only=False):
        attempted = []
        queried = set()
        cancellation_cycles = []
        cancellation_queried = set()
        prior_quantity = context.remaining_exposure
        coverage = _UNKNOWN_PROTECTION
        try:
            if reconcile:
                for submission in context.protection_submissions.values():
                    cancellation = submission.cancellation
                    if cancellation is not None:
                        if (flat_only and cancellation.state is ProtectionCancellationState.UNRESOLVED
                                and self.clock() >= cancellation.next_lookup_at):
                            cancellation.lookup_attempts += 1
                            cancellation_cycles.append(submission)
                            try:
                                self._query_cancellation(context, submission)
                            except ExchangeError:
                                continue
                            cancellation_queried.add(submission.intent.client_id)
                        continue
                    if (submission.state is not ProtectionSubmissionState.UNRESOLVED
                            or submission.attempts >= _PROTECTION_LOOKUP_ATTEMPTS
                            or self.clock() < submission.next_attempt_at):
                        continue
                    submission.attempts += 1
                    submission.needs_query = True
                    attempted.append(submission)
                    try:
                        observation = self.exchange.protection_order(submission.intent)
                        self._observe_protection(context, submission, observation)
                    except ExchangeError:
                        continue
                    queried.add(submission.intent.client_id)
            quantity = self._attributable_quantity(context)
            if quantity is None:
                return None
            if flat_only and quantity > 0 and not attempted and not cancellation_cycles:
                # Cleanup only read the position. An unchanged quantity does
                # not supply a new coverage observation.
                if quantity == prior_quantity:
                    coverage = context.latest_protection_coverage
                return None
            try:
                orders = self._owned_open_orders(context, cleanup=flat_only and quantity == 0)
            except ExchangeError:
                for submission in context.protection_submissions.values():
                    if submission.state is ProtectionSubmissionState.PRESENT and submission.cancellation is None:
                        submission.state = ProtectionSubmissionState.UNRESOLVED
                        submission.needs_query = True
                raise
            if orders is not None:
                states = self._protection_coverage(context, quantity, orders, queried, cancellation_queried)
                tp_state, sl_state = states
                coverage = states if quantity > 0 else (
                    ProtectionState.UNKNOWN if tp_state is ProtectionState.VERIFIED else tp_state,
                    ProtectionState.UNKNOWN if sl_state is ProtectionState.VERIFIED else sl_state,
                )
                return quantity, orders, states
        finally:
            if context.terminal_fill_ready:
                context.latest_protection_coverage = coverage
            for submission in cancellation_cycles:
                self._finish_cancellation_cycle(context, submission)
            for submission in attempted:
                if submission.state is not ProtectionSubmissionState.UNRESOLVED:
                    continue
                submission.next_attempt_at = self.clock() + _PROTECTION_LOOKUP_INTERVAL
                if submission.attempts == _PROTECTION_LOOKUP_ATTEMPTS:
                    identity = submission.observation.identity if submission.observation is not None else None
                    self.alert(f"[{context.signal.symbol}] Protection {submission.intent.family} "
                               f"{submission.intent.client_id} exchange ID={identity.order_id if identity else 'unknown'} "
                               "still unresolved; automatic protection reconciliation exhausted, "
                               "operator reconciliation required")

    def _visible_protection(self, submission, order, quantity):
        intent = submission.intent
        observation = submission.observation
        if observation is None or order["identity"] != observation.identity:
            return ProtectionState.UNKNOWN
        try:
            if intent.family == "algo":
                submission.trigger_observed |= algo_trigger_evidence(order)
            reconciling = submission.attempts > 0 or observation.terminal or submission.needs_query
            visible = None
            if reconciling or intent.family == "ordinary":
                try:
                    visible = protection_observation(order, intent, "Protection open order")
                except ExchangeError:
                    if reconciling:
                        raise
            if intent.family == "ordinary":
                if visible is not None:
                    self._retain_protection_execution(submission, visible.executed)
                covers = take_profit_covers(order, Decimal(intent.price), quantity, intent.entry.position_side)
                if visible is None:
                    # A well-formed owned order can be inadequate without
                    # supplying execution evidence for the original intent.
                    if Decimal(order["executedQty"]) < submission.executed:
                        return ProtectionState.UNKNOWN
                    covers = False
            else:
                covers = stop_loss_covers(order, Decimal(intent.price), quantity,
                                          intent.entry.position_side, intent.working_type)
        except ExchangeError:
            return ProtectionState.UNKNOWN
        # Keep validated cumulative execution even if this row cannot confirm coverage.
        if observation.terminal or submission.trigger_observed or submission.needs_query:
            return ProtectionState.UNKNOWN
        submission.state = ProtectionSubmissionState.PRESENT
        submission.attempts = 0
        submission.next_attempt_at = 0
        return ProtectionState.VERIFIED if covers else ProtectionState.INADEQUATE

    def _protection_coverage(self, context, quantity, orders, queried, cancellation_queried):
        by_client = {order["identity"].client_id: order for order in orders}
        states = {"ordinary": ProtectionState.ABSENT, "algo": ProtectionState.ABSENT}
        for client_id, submission in context.protection_submissions.items():
            if submission.state in (ProtectionSubmissionState.REJECTED, ProtectionSubmissionState.TERMINAL):
                continue
            intent = submission.intent
            order = by_client.get(client_id)
            observation = submission.observation
            cancellation = submission.cancellation
            if cancellation is not None:
                if order is not None:
                    # An outstanding row contradicts terminal resolution. It
                    # can still carry execution or trigger evidence. Its
                    # presence cannot reset either reconciliation budget.
                    try:
                        if intent.family == "algo":
                            submission.trigger_observed |= algo_trigger_evidence(order)
                        visible = protection_observation(order, intent, "Cleanup open order")
                        if visible.identity == observation.identity:
                            self._retain_protection_execution(submission, visible.executed)
                    except ExchangeError:
                        pass
                elif (client_id in cancellation_queried and observation.terminal and not submission.trigger_observed
                      and quantity == 0):
                    cancellation.state = ProtectionCancellationState.RESOLVED
                    submission.state = ProtectionSubmissionState.TERMINAL
                    continue
                states[intent.family] = ProtectionState.UNKNOWN
                continue
            if (submission.attempts == _PROTECTION_LOOKUP_ATTEMPTS and client_id not in queried):
                state = ProtectionState.UNKNOWN
            elif order is not None:
                state = self._visible_protection(submission, order, quantity)
            elif (client_id in queried and observation.terminal and not submission.trigger_observed
                  and (intent.family == "algo"
                       or quantity <= remaining_quantity(Decimal(intent.quantity), observation.executed))):
                submission.state = ProtectionSubmissionState.TERMINAL
                continue
            else:
                state = ProtectionState.UNKNOWN

            if state is ProtectionState.UNKNOWN:
                submission.state = ProtectionSubmissionState.UNRESOLVED
                submission.needs_query = True
            if states[intent.family] is not ProtectionState.ABSENT:
                state = ProtectionState.UNKNOWN
            states[intent.family] = state
        return states["ordinary"], states["algo"]

    def _report_protection(self, context, states):
        tp_state, sl_state = states
        self.alert(f"[{context.signal.symbol}] Protection not confirmed "
                   f"(take-profit={tp_state.value}, stop-loss={sl_state.value})")

    def _protection_repair_open(self, context):
        return context.protection_expiry is None and self.clock() < context.protection_until

    def _expire_protection_monitoring(self, context):
        if (not context.terminal_fill_ready or context.protection_expiry is not None
                or self._protection_repair_open(context)):
            return
        if context.protection_monitoring is ProtectionMonitoringState.VERIFIED:
            context.protection_expiry = ProtectionMonitoringState.EXPIRED_VERIFIED
            return
        context.protection_expiry = ProtectionMonitoringState.OPERATOR_HANDOFF
        tp_state, sl_state = context.latest_protection_coverage or _UNKNOWN_PROTECTION
        unresolved = []
        for submission in context.protection_submissions.values():
            if submission.state is ProtectionSubmissionState.UNRESOLVED:
                identity = submission.observation.identity if submission.observation is not None else None
                unresolved.append(f"{submission.intent.family} {submission.intent.client_id} "
                                  f"exchange ID={identity.order_id if identity else 'unknown'}")
        exposure = context.remaining_exposure if context.remaining_exposure is not None else "unknown"
        self.alert(f"[{context.signal.symbol}] Unresolved protection monitoring expired for entry "
                   f"{context.intent.client_order_id} orderId={context.order_id}, confirmed qty={context.filled}; "
                   f"last known attributable exposure={exposure}, take-profit={tp_state.value}, "
                   f"stop-loss={sl_state.value}; unresolved submissions={', '.join(unresolved) or 'none'}; "
                   "600-second automatic repair window ended, operator reconciliation required")

    @staticmethod
    def _protection_cancellation_pending(context):
        return any(s.cancellation is not None and s.cancellation.state is not ProtectionCancellationState.RESOLVED
                   for s in context.protection_submissions.values())

    def ensure_protection(self, context, *, reconcile=False):
        if self.config.dry_run:
            return False
        signal = context.signal
        with self._symbol_lock(signal.symbol):
            with self._lock:
                if self._active.get(signal.symbol) is not context:
                    return False
            if context.intent is None or not context.terminal_fill_ready:
                return False
            self._expire_protection_monitoring(context)
            if context.protection_expiry is not None or self._protection_cancellation_pending(context):
                return False
            try:
                return self._check_protection(context, reconcile=reconcile)
            finally:
                self._expire_protection_monitoring(context)

    def _check_protection(self, context, *, reconcile):
        signal = context.signal
        snapshot = self._ownership_snapshot(context, reconcile=reconcile)
        if snapshot is None or snapshot[0] <= 0:
            return False
        quantity, _, states = snapshot

        def recheck_stop():
            if not self._protection_repair_open(context):
                return Decimal(0)
            try:
                current = self._ownership_snapshot(context)
            except ExchangeError:
                self.alert(f"[{signal.symbol}] Stop-loss eligibility recheck unavailable")
                return Decimal(0)
            if current is None or current[0] <= 0:
                return Decimal(0)
            states = current[2]
            if ProtectionState.UNKNOWN in states or states[1] is not ProtectionState.ABSENT:
                return Decimal(0)
            return current[0]

        if (ProtectionState.UNKNOWN not in states and ProtectionState.ABSENT in states
                and self._protection_repair_open(context)):
            tp, sl = protection_prices(context.average, signal.side, self.config.tpsl_pct)
            outcomes = dict.fromkeys(("ordinary", "algo"), ProtectionPlacementOutcome.NOT_ATTEMPTED)
            try:
                self.exchange.protect(
                    context.intent, quantity, tp, sl,
                    place_tp=states[0] is ProtectionState.ABSENT, place_sl=states[1] is ProtectionState.ABSENT,
                    register=lambda intent: self._register_protection(context, intent),
                    acknowledge=lambda submission, observation: self._observe_protection(context, submission, observation),
                    record_outcome=outcomes.__setitem__,
                    recheck_stop=recheck_stop,
                    can_submit=lambda: self._protection_repair_open(context),
                )
            except ExchangeError:
                # A metadata failure may follow a successful first leg. Keep
                # the post-placement observation and report each leg separately.
                if (ProtectionPlacementOutcome.AMBIGUOUS not in outcomes.values()
                        and ProtectionPlacementOutcome.PRE_SUBMISSION_FAILURE not in outcomes.values()):
                    raise
            finally:
                log.info("[%s] Protection placement (take-profit=%s, stop-loss=%s)", signal.symbol,
                         outcomes["ordinary"].value, outcomes["algo"].value)
                for submission in context.protection_submissions.values():
                    if (submission.state is ProtectionSubmissionState.UNRESOLVED
                            and submission.observation is None and not submission.needs_query):
                        submission.needs_query = True
                        intent = submission.intent
                        self.alert(f"[{signal.symbol}] Protection submission outcome unknown "
                                   f"({intent.family} {intent.client_id}); reservation retained")
            try:
                snapshot = self._ownership_snapshot(context)
            except ExchangeError:
                self._report_protection(context, _UNKNOWN_PROTECTION)
                return False
            if snapshot is None or snapshot[0] <= 0:
                return False
            states = snapshot[2]
        if states != (ProtectionState.VERIFIED, ProtectionState.VERIFIED):
            if not any(s.state is ProtectionSubmissionState.UNRESOLVED and s.attempts == _PROTECTION_LOOKUP_ATTEMPTS
                       for s in context.protection_submissions.values()):
                self._report_protection(context, states)
            return False
        return True

    def on_user_update(self, message):
        # Websocket is a wakeup hint, never a second order-writing path.
        if message.get("e") not in ("ORDER_TRADE_UPDATE", "ACCOUNT_UPDATE", "ALGO_UPDATE"):
            return False
        self.wake.set()
        return True

    def monitor_once(self):
        with self._lock:
            contexts = list(self._active.values())
        for context in contexts:
            if self.stop.is_set():
                return
            symbol = context.signal.symbol
            symbol_lock = self._symbol_lock(symbol)
            if not symbol_lock.acquire(blocking=False):
                # A worker may hold this lock throughout fill confirmation.
                # Leave the lifecycle untouched for a later pass.
                continue
            try:
                if self.stop.is_set():
                    return
                with self._lock:
                    if self._active.get(symbol) is not context:
                        continue
                try:
                    if context.entry_state == EntryState.UNCERTAIN:
                        self._reconcile_uncertain_entry(context)
                    elif context.entry_state == EntryState.CONFIRMED:
                        if context.filled == 0:
                            self._monitor_pending_entry(context)
                        else:
                            self.ensure_protection(context, reconcile=True)
                except ExchangeError:
                    self.alert(f"[{symbol}] Monitor state unknown. Cleanup deferred")
                    continue
                self._try_cleanup(symbol)
            finally:
                symbol_lock.release()

    def monitor(self, on_ready=lambda: None):
        # Exercise the polling path in the monitor thread before allowing entries.
        self.monitor_once()
        on_ready()
        while not self.stop.is_set():
            self.wake.wait(5)
            self.wake.clear()
            if not self.stop.is_set():
                self.monitor_once()

    def shutdown(self):
        with self._mutation_boundary:
            first = not self.stop.is_set()
            self.stop.set()
        self.wake.set()
        return first

    def reconcile_shutdown(self):
        """Run one final pass after workers and the monitor have drained."""
        with self._mutation_boundary:
            if not self.stop.is_set():
                raise RuntimeError("Shutdown reconciliation requires closed admission")
            if self._shutdown_reconciled:
                return
            self._shutdown_reconciled = True
        with self._lock:
            contexts = list(self._active.values())
        for context in contexts:
            symbol = context.signal.symbol
            with self._symbol_lock(symbol):
                try:
                    if context.entry_state is EntryState.UNCERTAIN:
                        self._reconcile_uncertain_entry(context)
                    elif context.entry_state is EntryState.CONFIRMED and not context.terminal_fill_ready:
                        self._monitor_pending_entry(context)
                    elif (context.terminal_fill_ready and self._protection_repair_open(context)
                          and not self._protection_cancellation_pending(context)):
                        self.ensure_protection(context, reconcile=True)
                    else:
                        self.cleanup_if_flat(symbol)
                except ExchangeError as error:
                    log.warning("[%s] Shutdown reconciliation deferred (%s)", symbol, type(error).__name__)
                except Exception as error:
                    # A programming failure must not hide other symbols' handoffs.
                    log.error("[%s] Shutdown reconciliation failed (%s)", symbol, type(error).__name__)
                finally:
                    with self._lock:
                        retained = self._active.get(symbol) is context
                    if retained:
                        self._report_shutdown_handoff(context)

    def _report_shutdown_handoff(self, context):
        tp, sl = context.latest_protection_coverage or _UNKNOWN_PROTECTION
        protection = []
        for submission in context.protection_submissions.values():
            observation = submission.observation
            cancellation = submission.cancellation
            protection.append(
                f"{submission.intent.family} client ID={submission.intent.client_id} "
                f"exchange ID={observation.identity.order_id if observation else 'unknown'} "
                f"state={submission.state.value} last status={observation.status if observation else 'unknown'} "
                f"executed qty={submission.executed} trigger observed={submission.trigger_observed} "
                f"cancellation={cancellation.state.value if cancellation else 'none'}"
            )
        log.critical(
            "[%s] Shutdown operator handoff (testnet=%s). Entry client ID=%s orderId=%s position side=%s "
            "state=%s last status=%s executed qty=%s observed average=%s confirmed qty=%s cancellation attempts=%s. "
            "Last attributable exposure=%s last take-profit=%s last stop-loss=%s ownership conflict=%s. "
            "protection orders=%s. Monitoring ended. Reconcile the entry, position and both order families "
            "in the configured account and environment before resuming on this symbol.",
            context.signal.symbol, self.config.binance_testnet, context.intent.client_order_id,
            context.order_id or "unknown", context.intent.position_side, context.entry_state.value,
            context.observed_status or "unknown",
            context.observed_quantity, context.observed_average, context.filled, context.cancel_attempts,
            context.remaining_exposure if context.remaining_exposure is not None else "unknown",
            tp.value, sl.value, context.ownership_conflict is not None,
            "; ".join(protection) or "none",
        )
