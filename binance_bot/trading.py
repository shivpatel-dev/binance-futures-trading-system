"""Trading decisions and lifecycle, independent of Binance and Telegram clients."""
from decimal import Decimal
import logging
import threading
import time
from uuid import uuid4

from .exchange import ExchangeError, OrderRejected, TERMINAL_ORDER_STATUSES
from .models import ActiveOrder, EntryIntent, EntryMode, EntryState, Side

log = logging.getLogger(__name__)
_ENTRY_LOOKUP_ATTEMPTS = 3
_ENTRY_LOOKUP_INTERVAL = 5
_ENTRY_RECONCILE_ATTEMPTS = 6
_ENTRY_RECONCILE_INTERVAL = 5
_ENTRY_CANCEL_ATTEMPTS = 2
_ENTRY_CANCEL_INTERVAL = 5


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
            return self._execute(signal)

    def _execute(self, signal):
        if self.stop.is_set():
            return None
        with self._lock:
            owned = signal.symbol in self._active
        if owned:
            self.alert(f"[{signal.symbol}] Symbol already reserved; entry skipped")
            return None
        filters = self.exchange.filters(signal.symbol)
        deadline = self.clock() + self.config.order_lifetime_sec
        next_wait_alert = None
        while not self.stop.is_set():
            mark = self.exchange.mark_price(signal.symbol)
            if signal.mode == EntryMode.CMP or signal.bounds[0] <= mark <= signal.bounds[1]:
                break
            now = self.clock()
            if now >= deadline:
                self.alert(f"[{signal.symbol}] Entry range timed out")
                return None
            if self.config.verbose_alerts and (next_wait_alert is None or now >= next_wait_alert):
                self.alert(f"[{signal.symbol}] Waiting for entry range")
                next_wait_alert = now + 30
            self.wait(1)
        else:
            return None
        price = Decimal(filters.price(mark))
        quantity = filters.size(self.config.trade_amount * self.config.default_leverage, price)
        if self.config.dry_run:
            tp, sl = protection_prices(price, signal.side, self.config.tpsl_pct)
            self.alert(f"[{signal.symbol}] DRY_RUN MARKET qty={quantity} near {price}; TP={filters.price(tp)} SL={filters.price(sl)}")
            return tp, sl
        if self.stop.is_set():
            return None
        try:
            dual = self.exchange.dual_side(refresh=True)
            if not self.exchange.position(signal.symbol, dual=dual).flat or self.exchange.open_orders(signal.symbol):
                self.alert(f"[{signal.symbol}] Existing exposure or open orders; entry skipped")
                return None
        except ExchangeError:
            self.alert(f"[{signal.symbol}] Admission snapshots unavailable; entry skipped")
            return None
        if self.stop.is_set():
            return None
        intent = EntryIntent(signal, f"bfts{uuid4().hex}", filters.quantity(quantity),
                             signal.side.value if dual else "BOTH")
        context = ActiveOrder(signal, None, intent=intent, entry_state=EntryState.RESERVED)
        with self._lock:
            self._active[signal.symbol] = context
        try:
            self.exchange.leverage(signal.symbol, self.config.default_leverage)
            if self.stop.is_set():
                return None
            # From this point even an unexpected exception can follow an entry write.
            context.entry_state = EntryState.UNCERTAIN
        finally:
            if context.entry_state == EntryState.RESERVED:
                with self._lock:
                    del self._active[signal.symbol]

        try:
            result = self.exchange.entry(intent)
            self._confirm_entry(context, result)
        except OrderRejected:
            context.entry_state = EntryState.NO_FILL
            self.alert(f"[{signal.symbol}] Entry {intent.client_order_id} rejected")
            self._try_cleanup(signal.symbol)
            return None
        except ExchangeError:
            return context
        finally:
            if context.entry_state == EntryState.UNCERTAIN:
                self.alert(f"[{signal.symbol}] Entry {intent.client_order_id} submission uncertain; monitor will reconcile")
                self.wake.set()

        deadline = self.clock() + self.config.order_lifetime_sec
        while not self.stop.is_set() and self.clock() < deadline:
            try:
                if self.reconcile(context):
                    if context.entry_state == EntryState.NO_FILL:
                        self._try_cleanup(signal.symbol)
                    return context
            except ExchangeError:
                self.alert(f"[{signal.symbol}] Fill/protection query unavailable; retaining order context")
            self.wait(1)
        # The runtime monitor retains unresolved orders rather than losing a late fill.
        self.alert(f"[{signal.symbol}] Entry confirmation pending; monitor will reconcile")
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
            if context.terminal_fill_ready:
                return self._attach_entry_protection(context)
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
        context.cancel_attempts += 1
        query_error = None
        try:
            order = self.exchange.cancel_order(symbol, context.order_id, intent=context.intent)
            self._observe_entry(context, order)
        except ExchangeError:
            self.alert(f"[{symbol}] Entry cancellation unconfirmed; querying the original order")
        finally:
            # Re-read even if the write raises. Preserve an unexpected write
            # exception if the follow-up read also fails with an exchange error.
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
        context.terminal_fill_ready = True
        return self._attach_entry_protection(context)

    def _attach_entry_protection(self, context):
        quantity = context.observed_quantity
        # Query before any attachment, including after an ambiguous prior write.
        self.ensure_protection(context, filled_quantity=quantity)
        context.filled = quantity
        context.protection_until = self.clock() + 600
        self.alert(f"[{context.signal.symbol}] Filled qty={quantity} average={context.average}")
        return True

    def _monitor_pending_entry(self, context):
        if context.terminal_fill_ready:
            self.reconcile(context)
            return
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
            if context is None or context.entry_state in {EntryState.RESERVED, EntryState.UNCERTAIN}:
                return False
            if context.entry_state == EntryState.CONFIRMED and context.filled == 0:
                return False
            dual = self.exchange.dual_side(refresh=True)
            if not self.exchange.position(symbol, dual=dual).flat:
                return False
            if self.exchange.open_orders(symbol):
                if not context.cleanup_alerted:
                    self.alert(f"[{symbol}] Flat with outstanding orders; ownership retained for operator review")
                    context.cleanup_alerted = True
                return False
            with self._lock:
                del self._active[symbol]
            return True

    def _try_cleanup(self, symbol):
        try:
            self.cleanup_if_flat(symbol)
        except ExchangeError:
            self.alert(f"[{symbol}] Cleanup deferred: exchange state unavailable")

    def ensure_protection(self, context, *, filled_quantity=None):
        if self.config.dry_run:
            return False
        signal = context.signal
        with self._symbol_lock(signal.symbol):
            position = self.exchange.position(signal.symbol)
            orders = self.exchange.open_orders(signal.symbol)
            # Both reads must succeed. No mutation follows unknown position/orders.
            quantity = position.quantity(signal.side)
            if filled_quantity is not None:
                quantity = min(quantity, filled_quantity)
            if quantity <= 0:
                return False
            tp, sl = protection_prices(context.average, signal.side, self.config.tpsl_pct)
            filters = self.exchange.filters(signal.symbol)
            close_side = "SELL" if signal.side == Side.LONG else "BUY"
            matching = [order for order in orders if order.get("side") == close_side
                        and order.get("positionSide", "BOTH") in {"BOTH", signal.side.value}]
            has_tp = any(order.get("type") == "LIMIT" and filters.price(order.get("price", 0)) == filters.price(tp)
                         for order in matching)
            has_sl = any(order.get("type") in {"STOP", "STOP_MARKET"} for order in matching)
            if not (has_tp and has_sl):
                self.exchange.protect(signal, quantity, tp, sl, place_tp=not has_tp, place_sl=not has_sl)
                # Re-query to verify, but never repeat an unconfirmed write in this call.
                orders = self.exchange.open_orders(signal.symbol)
                matching = [order for order in orders if order.get("side") == close_side
                            and order.get("positionSide", "BOTH") in {"BOTH", signal.side.value}]
                has_tp = any(order.get("type") == "LIMIT" and filters.price(order.get("price", 0)) == filters.price(tp)
                             for order in matching)
                has_sl = any(order.get("type") in {"STOP", "STOP_MARKET"} for order in matching)
            if not (has_tp and has_sl):
                self.alert(f"[{signal.symbol}] Protection not confirmed")
            return has_tp and has_sl

    def on_user_update(self, message):
        # Websocket is a wakeup hint, never a second order-writing path.
        if message.get("e") in {"ORDER_TRADE_UPDATE", "ACCOUNT_UPDATE", "ALGO_UPDATE"}:
            self.wake.set()

    def monitor_once(self):
        with self._lock:
            contexts = list(self._active.values())
        for context in contexts:
            if self.stop.is_set():
                return
            symbol = context.signal.symbol
            with self._symbol_lock(symbol):
                with self._lock:
                    if self._active.get(symbol) is not context:
                        continue
                try:
                    if context.entry_state == EntryState.UNCERTAIN:
                        self._reconcile_uncertain_entry(context)
                    elif context.entry_state == EntryState.CONFIRMED:
                        if context.filled == 0:
                            self._monitor_pending_entry(context)
                        elif self.clock() < context.protection_until:
                            self.ensure_protection(context)
                except ExchangeError:
                    self.alert(f"[{symbol}] Monitor state unknown. Cleanup deferred")
                    continue
                self._try_cleanup(symbol)

    def monitor(self):
        while not self.stop.is_set():
            self.wake.wait(5)
            self.wake.clear()
            if not self.stop.is_set():
                self.monitor_once()

    def shutdown(self):
        self.stop.set()
        self.wake.set()
