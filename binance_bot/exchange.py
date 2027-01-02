"""Binance transport and exchange precision. No clients are created on import."""
import asyncio
from concurrent.futures import Future
from copy import deepcopy
from dataclasses import dataclass, field
from decimal import Decimal, InvalidOperation, ROUND_DOWN, ROUND_UP, localcontext
import logging
import re
import threading
import time
from uuid import uuid4

from .models import (
    OrderIdentity, Position, ProtectionCancellationResponse, ProtectionIntent, ProtectionObservation,
    ProtectionPlacementOutcome, ProtectionSubmissionState, Side, TradeSignal,
)

log = logging.getLogger(__name__)

TERMINAL_ORDER_STATUSES = {"FILLED", "CANCELED", "REJECTED", "EXPIRED", "EXPIRED_IN_MATCH"}
_ORDER_STATUSES = TERMINAL_ORDER_STATUSES | {"NEW", "PARTIALLY_FILLED"}
_POSITION_SIDES = ("BOTH", "LONG", "SHORT")
_CONTRACT_STATUSES = (
    "PENDING_TRADING", "TRADING", "PRE_DELIVERING", "DELIVERING", "DELIVERED",
    "PRE_SETTLE", "SETTLING", "CLOSE", "TRADING_HALT", "TRADING_CANCEL_ONLY",
)
_ORDER_TYPES = ("LIMIT", "MARKET", "STOP", "STOP_MARKET", "TAKE_PROFIT", "TAKE_PROFIT_MARKET",
                "TRAILING_STOP_MARKET")
_DECIMAL_TEXT = re.compile(r"[+-]?[0-9]+(?:\.[0-9]+)?")
# Documented new-order rejections. A duplicate client ID or transport/server
# error can leave an order under this identity and is deliberately excluded.
_ENTRY_REJECTION_CODES = {-1102, -1106, -1121, -2010, -2019, -4131}
_STOP_FALLBACK_CODES = {-1106, -4136}
_PROTECTION_REJECTION_CODES = _STOP_FALLBACK_CODES | {-1102, -1121, -2019, -2021, -2022}
_ALGO_TRIGGER_STATUSES = ("TRIGGERING", "TRIGGERED", "FINISHED", "REJECTED")
_ALGO_TERMINAL_STATUSES = ("CANCELED", "EXPIRED")
_STREAM_CLOSE_TIMEOUT = 15
_METADATA_LIFETIME_SECONDS = 60


class ExchangeError(RuntimeError):
    """Remote failure or untrustworthy remote state (never an empty success)."""


class OrderRejected(ExchangeError):
    def __init__(self, code):
        self.code = code
        super().__init__(f"Order rejected (code {code})")


class MutationPrevented(RuntimeError):
    """Local authorization was denied before invoking the SDK."""


def retry_call(operation, *, retryable, attempts=3, backoff=0.6, sleep=None):
    sleep = sleep or time.sleep
    for attempt in range(attempts):
        try:
            return operation()
        except Exception as error:
            if not retryable(error) or attempt == attempts - 1:
                raise
            sleep(backoff * 2 ** attempt)


def _require_symbol(response, symbol, operation):
    if not isinstance(response, dict) or response.get("symbol") != symbol:
        raise ExchangeError(f"{operation}: missing or mismatched response symbol")


def _require_symbol_rows(response, symbol, operation):
    if not isinstance(response, list):
        raise ExchangeError(f"{operation}: invalid response list")
    for row in response:
        _require_symbol(row, symbol, operation)


def _remote_decimal(data, field, operation, *, default=None):
    value = data.get(field, default)
    if type(value) is not int and (not isinstance(value, str) or not _DECIMAL_TEXT.fullmatch(value)):
        raise ExchangeError(f"{operation}: invalid {field}")
    try:
        amount = Decimal(value)
    except InvalidOperation:
        raise ExchangeError(f"{operation}: invalid {field}") from None
    if not amount.is_finite():
        raise ExchangeError(f"{operation}: invalid {field}")
    return amount


def _order_quantities(data, operation):
    status = data.get("status")
    if not isinstance(status, str) or status not in _ORDER_STATUSES:
        raise ExchangeError(f"{operation}: invalid status")
    original = _remote_decimal(data, "origQty", operation)
    executed = _remote_decimal(data, "executedQty", operation)
    if (original <= 0 or executed < 0 or executed > original
            or (status == "FILLED") != (executed == original)
            or (status == "PARTIALLY_FILLED" and executed == 0)
            or (status in {"NEW", "REJECTED"} and executed != 0)):
        raise ExchangeError(f"{operation}: inconsistent order quantities")
    return original, executed


def _validate_order_snapshot(data, operation):
    original, executed = _order_quantities(data, operation)
    average = _remote_decimal(data, "avgPrice", operation, default="0")
    quote = _remote_decimal(data, "cumQuote", operation, default="0")
    if average < 0 or quote < 0 or (executed == 0 and (average != 0 or quote != 0)):
        raise ExchangeError(f"{operation}: inconsistent fill price or quote")
    return original


def _validate_entry_snapshot(data, intent, operation):
    original = _validate_order_snapshot(data, operation)
    if data.get("clientOrderId") != intent.client_order_id:
        raise ExchangeError(f"{operation}: mismatched response clientOrderId")
    if (data.get("side") != intent.side or data.get("positionSide") != intent.position_side
            or data.get("type") != "MARKET" or data.get("origType", "MARKET") != "MARKET"
            or data.get("reduceOnly", False) is not False or data.get("closePosition", False) is not False
            or original != Decimal(intent.quantity)):
        raise ExchangeError(f"{operation}: response does not match entry intent")


def _validate_open_order(data, operation):
    order_type = data.get("type")
    if (not isinstance(order_type, str) or not order_type.strip()
            or data.get("side") not in ("BUY", "SELL")
            or data.get("positionSide") not in _POSITION_SIDES):
        raise ExchangeError(f"{operation}: invalid order fields")
    if order_type == "LIMIT" and _remote_decimal(data, "price", operation) <= 0:
        raise ExchangeError(f"{operation}: invalid price")


def _response_bool(data, field, operation):
    value = data.get(field)
    if type(value) is not bool:
        raise ExchangeError(f"{operation}: invalid {field}")
    return value


def remaining_quantity(original, executed):
    with localcontext() as arithmetic:
        scale = min(original.as_tuple().exponent, executed.as_tuple().exponent)
        arithmetic.prec = max(arithmetic.prec, original.adjusted() - scale + 1)
        return original - executed


def take_profit_covers(order, price, quantity, position_side):
    """Evaluate an owned ordinary LIMIT order against the observed exposure."""
    operation = "Take-profit snapshot"
    original, executed = _order_quantities(order, operation)
    limit = _remote_decimal(order, "price", operation)
    reduce_only = _response_bool(order, "reduceOnly", operation)
    close_position = _response_bool(order, "closePosition", operation)
    time_in_force = order.get("timeInForce")
    if (order["status"] not in ("NEW", "PARTIALLY_FILLED")
            or order.get("origType") != "LIMIT" or close_position or limit <= 0
            or time_in_force not in ("GTC", "IOC", "FOK", "GTX", "GTD", "RPI")):
        raise ExchangeError(f"{operation}: inconsistent open LIMIT order")
    if time_in_force == "GTC" and "goodTillDate" in order:
        expiry = order["goodTillDate"]
        if type(expiry) is not int or expiry != 0:
            raise ExchangeError(f"{operation}: inconsistent GTC expiry")
    return (time_in_force == "GTC" and limit == price and remaining_quantity(original, executed) == quantity
            and reduce_only == (position_side == "BOTH"))


def stop_loss_covers(order, price, quantity, position_side, working_type):
    """Evaluate an owned conditional STOP_MARKET before it has triggered."""
    operation = "Stop-loss snapshot"
    if order.get("algoType") != "CONDITIONAL" or order.get("algoStatus") != "NEW":
        raise ExchangeError(f"{operation}: order is not confirmed armed")
    if (("actualOrderId" in order and order["actualOrderId"] != "")
            or ("triggerTime" in order and (type(order["triggerTime"]) is not int or order["triggerTime"] != 0))):
        raise ExchangeError(f"{operation}: trigger evidence contradicts NEW status")
    trigger = _remote_decimal(order, "triggerPrice", operation)
    close_position = _response_bool(order, "closePosition", operation)
    reduce_only = _response_bool(order, "reduceOnly", operation)
    price_protect = _response_bool(order, "priceProtect", operation)
    reference = order.get("workingType")
    if trigger <= 0 or reference not in ("MARK_PRICE", "CONTRACT_PRICE"):
        raise ExchangeError(f"{operation}: invalid trigger configuration")

    # A close-all stop has no fixed quantity. Binance represents this as zero
    # when the quantity field is present.
    if close_position:
        if reduce_only or ("quantity" in order and _remote_decimal(order, "quantity", operation) != 0):
            raise ExchangeError(f"{operation}: conflicting close-position fields")
        closes_exposure = True
    else:
        fixed = _remote_decimal(order, "quantity", operation)
        if fixed <= 0:
            raise ExchangeError(f"{operation}: invalid fixed quantity")
        closes_exposure = fixed == quantity and reduce_only == (position_side == "BOTH")
    # The existing submission leaves priceProtect at Binance's false default.
    return trigger == price and reference == working_type and not price_protect and closes_exposure


def _order_identity(data, family, operation):
    id_field, client_field = ("orderId", "clientOrderId") if family == "ordinary" else ("algoId", "clientAlgoId")
    order_id, client_id = data.get(id_field), data.get(client_field)
    if type(order_id) is not int or order_id <= 0:
        raise ExchangeError(f"{operation}: invalid {id_field}")
    if not isinstance(client_id, str) or not client_id.strip():
        raise ExchangeError(f"{operation}: invalid {client_field}")
    return OrderIdentity(family, order_id, client_id)


def algo_trigger_evidence(data):
    trigger_time = data.get("triggerTime")
    return (data.get("algoStatus") in _ALGO_TRIGGER_STATUSES
            or bool(data.get("actualOrderId"))
            or (type(trigger_time) is int and trigger_time > 0)
            or bool(data.get("actualType"))
            or _remote_decimal(data, "actualQty", "Stop trigger history", default="0") != 0
            or _remote_decimal(data, "actualPrice", "Stop trigger history", default="0") != 0)


def _algo_cancellation_response(data, intent, identity, operation):
    # The documented reply contains the two IDs and success metadata. Check
    # any original-order fields supplied with a trigger observation as well.
    expected = {
        "symbol": intent.entry.signal.symbol, "algoType": "CONDITIONAL", "orderType": intent.order_type,
        "type": intent.order_type, "side": intent.side, "positionSide": intent.entry.position_side,
        "workingType": intent.working_type,
    }
    if (not isinstance(data, dict) or _order_identity(data, "algo", operation) != identity
            or any(field in data for field in ("orderId", "clientOrderId", "status"))
            or any(data.get(field, value) != value for field, value in expected.items())):
        raise ExchangeError(f"{operation}: response does not match original stop identity or intent")
    for field, value in (("closePosition", intent.close_position), ("reduceOnly", intent.reduce_only),
                         ("priceProtect", intent.price_protect)):
        if field in data and _response_bool(data, field, operation) != value:
            raise ExchangeError(f"{operation}: response does not match original stop intent")
    for field, value in (("triggerPrice", intent.price), ("quantity", intent.quantity or "0")):
        if field in data and _remote_decimal(data, field, operation) != Decimal(value):
            raise ExchangeError(f"{operation}: response does not match original stop intent")

    # Malformed acknowledgement metadata or a different trigger field cannot
    # erase a well-formed trigger indication for the verified algo identity.
    status = data.get("algoStatus", "CANCELED")
    actual_order = data.get("actualOrderId", "")
    actual_type = data.get("actualType", "")
    trigger_time = data.get("triggerTime", 0)
    order_valid = isinstance(actual_order, str) and (actual_order == "" or bool(re.fullmatch(r"[1-9][0-9]*", actual_order)))
    type_valid = isinstance(actual_type, str) and (actual_type == "" or bool(actual_type.strip()))
    time_valid = type(trigger_time) is int and trigger_time >= 0
    history_valid = order_valid and type_valid and time_valid
    triggered = (status in _ALGO_TRIGGER_STATUSES
                 or (order_valid and actual_order != "") or (type_valid and actual_type != "")
                 or (time_valid and trigger_time > 0))
    for field in ("actualQty", "actualPrice"):
        try:
            amount = _remote_decimal(data, field, operation, default="0")
        except ExchangeError:
            history_valid = False
        else:
            history_valid &= amount >= 0
            triggered |= amount > 0
    acknowledged = (data.get("code") == "200" and data.get("msg") == "success"
                    and status == "CANCELED" and history_valid and not triggered)
    return ProtectionCancellationResponse(acknowledged, triggered=triggered)


def protection_observation(data, intent, operation):
    """Validate a placement acknowledgement or exact client-ID query response."""
    _require_symbol(data, intent.entry.signal.symbol, operation)
    identity = _order_identity(data, intent.family, operation)
    if (identity.client_id != intent.client_id or data.get("side") != intent.side
            or data.get("positionSide") != intent.entry.position_side
            or _response_bool(data, "closePosition", operation) != intent.close_position
            or _response_bool(data, "reduceOnly", operation) != intent.reduce_only):
        raise ExchangeError(f"{operation}: response does not match protection intent")

    if intent.family == "ordinary":
        original, executed = _order_quantities(data, operation)
        expiry = data.get("goodTillDate", 0)
        if (any(field in data for field in ("algoId", "clientAlgoId", "algoType", "algoStatus", "orderType"))
                or data.get("type") != intent.order_type or data.get("origType") != intent.order_type
                or data.get("timeInForce") != "GTC" or original != Decimal(intent.quantity)
                or _remote_decimal(data, "price", operation) != Decimal(intent.price)
                or type(expiry) is not int or expiry != 0):
            raise ExchangeError(f"{operation}: response does not match original limit intent")
        status = data["status"]
        return ProtectionObservation(identity, status, executed, terminal=status in TERMINAL_ORDER_STATUSES)

    status = data.get("algoStatus")
    if (any(field in data for field in ("orderId", "clientOrderId", "status"))
            or data.get("orderType") != intent.order_type or data.get("type", intent.order_type) != intent.order_type
            or data.get("algoType") != "CONDITIONAL"
            or status not in ("NEW",) + _ALGO_TRIGGER_STATUSES + _ALGO_TERMINAL_STATUSES
            or _remote_decimal(data, "triggerPrice", operation) != Decimal(intent.price)
            or data.get("workingType") != intent.working_type
            or _response_bool(data, "priceProtect", operation) != intent.price_protect
            or _remote_decimal(data, "quantity", operation, default="0" if intent.close_position else None)
            != Decimal(intent.quantity or "0")):
        raise ExchangeError(f"{operation}: response does not match original stop intent")
    trigger_time = data.get("triggerTime", 0)
    actual_order = data.get("actualOrderId", "")
    if type(trigger_time) is not int or trigger_time < 0 or not isinstance(actual_order, str):
        raise ExchangeError(f"{operation}: invalid trigger history")
    triggered = algo_trigger_evidence(data)
    # A terminal algo can have triggered earlier. Require explicit untriggered
    # evidence from the query, in addition to a terminal status.
    terminal = (status in _ALGO_TERMINAL_STATUSES and not triggered
                and data.get("actualOrderId") == "" and type(data.get("triggerTime")) is int)
    return ProtectionObservation(identity, status, terminal=terminal, triggered=triggered)


def round_to_step(value: Decimal, step: Decimal, *, up=False) -> Decimal:
    if step <= 0:
        raise ValueError("Exchange step must be positive")
    return (value / step).to_integral_value(rounding=ROUND_UP if up else ROUND_DOWN) * step


@dataclass(frozen=True)
class Filters:
    tick: Decimal
    step: Decimal
    min_qty: Decimal
    min_notional: Decimal

    def price(self, value) -> str:
        return format(round_to_step(Decimal(str(value)), self.tick), f".{max(0, -self.tick.normalize().as_tuple().exponent)}f")

    def quantity(self, value) -> str:
        return format(round_to_step(Decimal(str(value)), self.step), f".{max(0, -self.step.normalize().as_tuple().exponent)}f")

    def size(self, notional: Decimal, price: Decimal) -> Decimal:
        if price <= 0 or notional <= 0:
            raise ValueError("Sizing requires positive price and notional")
        requested = round_to_step(notional / price, self.step)
        # Minimums must round UP; rounding down can still violate the filter.
        minimum = round_to_step(max(self.min_qty, self.min_notional / price), self.step, up=True)
        return max(requested, minimum)


@dataclass(frozen=True)
class _Metadata:
    records: dict
    started: float
    generation: object = field(default_factory=object)


def _filter_index(row):
    filters = row.get("filters")
    if not isinstance(filters, list):
        raise ExchangeError("Invalid symbol filters")
    index = {}
    for item in filters:
        kind = item.get("filterType") if isinstance(item, dict) else None
        if not isinstance(kind, str) or not re.fullmatch(r"[A-Z][A-Z0-9_]*", kind):
            raise ExchangeError("Invalid symbol filter type")
        if kind in index:
            raise ExchangeError("Duplicate symbol filter")
        index[kind] = item
    return index


def _allows_market_entry(row, filters, side):
    status = row.get("status")
    if status not in _CONTRACT_STATUSES or row.get("contractStatus", status) != status:
        raise ExchangeError("Invalid contract status")
    types = row.get("orderTypes")
    if (not isinstance(types, list) or not types or any(value not in _ORDER_TYPES for value in types)
            or len(set(types)) != len(types)):
        raise ExchangeError("Invalid symbol order types")

    if "positionControlSide" in row:
        raise ExchangeError("Misplaced position restriction")
    restriction = "NONE"
    for kind, item in filters.items():
        if kind == "POSITION_RISK_CONTROL":
            restriction = item.get("positionControlSide")
            if restriction not in ("NONE", "LONG", "SHORT", "BOTH"):
                raise ExchangeError("Invalid position restriction")
        elif "positionControlSide" in item:
            raise ExchangeError("Ambiguous position restriction")
    return status == "TRADING" and "MARKET" in types and restriction not in ("BOTH", side.value)


def _parse_filters(filters):
    lot = filters.get("LOT_SIZE", {})
    minimum = filters.get("MIN_NOTIONAL", filters.get("NOTIONAL"))
    operation = "Symbol filters"
    notional = Decimal(0)
    if minimum is not None:
        if (("MIN_NOTIONAL" in filters and "NOTIONAL" in filters)
                or ("notional" in minimum and "minNotional" in minimum)):
            raise ExchangeError("Ambiguous minimum notional")
        notional = _remote_decimal(minimum, "notional" if "notional" in minimum else "minNotional", operation)
    result = Filters(_remote_decimal(filters.get("PRICE_FILTER", {}), "tickSize", operation),
                     _remote_decimal(lot, "stepSize", operation),
                     _remote_decimal(lot, "minQty", operation), notional)
    if result.tick <= 0 or result.step <= 0 or result.min_qty < 0 or result.min_notional < 0:
        raise ExchangeError("Invalid symbol filter bounds")
    return result


class BinanceExchange:
    def __init__(self, client, config, *, clock=time.monotonic):
        self.client = client
        self.config = config
        self._clock = clock
        self._metadata = None
        self._invalid_symbols = set()
        self._refresh = None
        self._metadata_lock = threading.Lock()
        self._dual = None
        self._mode_lock = threading.Lock()
        self._request_lock = threading.Lock()

    def _call(self, method, *, mutation=False, entry_submission=False, protection_submission=False,
              before_request=None, **kwargs):
        from binance.exceptions import BinanceAPIException, BinanceOrderException, BinanceRequestException
        from requests.exceptions import ConnectionError, Timeout

        if mutation and self.config.dry_run:
            raise ExchangeError("Exchange mutation blocked by DRY_RUN")

        def retryable(error):
            if isinstance(error, BinanceAPIException):
                return error.code in {-1001, -1007, -1021} or error.status_code in {429, 500, 502, 503, 504}
            return isinstance(error, (ConnectionError, Timeout))

        def request():
            # The synchronous SDK stores and reads its response on the shared client.
            with self._request_lock:
                operation = getattr(self.client, method)
                if not callable(operation):
                    raise TypeError("Exchange SDK operation is not callable")
                if before_request is not None and not before_request():
                    raise MutationPrevented("Exchange mutation prevented before SDK invocation")
                return operation(**kwargs)

        try:
            # Never blindly replay writes after ambiguous network/timeout results.
            return retry_call(request, retryable=retryable, attempts=1 if mutation else 3)
        except BinanceAPIException as error:
            if entry_submission:
                if error.status_code == 400 and error.code in _ENTRY_REJECTION_CODES:
                    raise OrderRejected(error.code) from None
            elif protection_submission:
                if error.status_code == 400 and error.code in _PROTECTION_REJECTION_CODES:
                    raise OrderRejected(error.code) from None
            elif mutation and error.code in {-1106, -4136}:
                raise OrderRejected(error.code) from None
            raise ExchangeError(f"{method} failed ({type(error).__name__})") from None
        except (BinanceOrderException, BinanceRequestException, ConnectionError, Timeout) as error:
            raise ExchangeError(f"{method} failed ({type(error).__name__})") from None

    def _read_metadata(self):
        started = None

        def start_attempt():
            # Called after SDK lock acquisition on every transport attempt.
            nonlocal started
            started = self._clock()
            return True

        data = self._call("futures_exchange_info", before_request=start_attempt)
        if not isinstance(data, dict) or not isinstance(data.get("symbols"), list):
            raise ExchangeError("Invalid exchange metadata")
        records = {}
        for row in data["symbols"]:
            symbol = row.get("symbol") if isinstance(row, dict) else None
            if not isinstance(symbol, str) or not symbol or symbol != symbol.strip():
                raise ExchangeError("Invalid exchange metadata symbol row")
            if symbol in records:
                raise ExchangeError("Duplicate exchange metadata symbol")
            records[symbol] = deepcopy(row)
        return _Metadata(records, started)

    def _fresh(self, snapshot):
        return self._clock() - snapshot.started < _METADATA_LIFETIME_SECONDS

    def metadata_current(self, generation):
        """Local authorization check only. Safe while holding the SDK lock."""
        with self._metadata_lock:
            current = self._metadata
            return current is not None and current.generation is generation and self._fresh(current)

    def _snapshot(self, symbol=None):
        # Never wait for the SDK, retries or another reader under this lock.
        with self._metadata_lock:
            current = self._metadata
            if current is not None and symbol not in self._invalid_symbols and self._fresh(current):
                return current
            refresh = self._refresh
            leader = refresh is None
            if leader:
                self._refresh = refresh = Future()

        if leader:
            try:
                snapshot = self._read_metadata()
                with self._metadata_lock:
                    if not self._fresh(snapshot):
                        raise ExchangeError("Exchange metadata expired during retrieval")
                    self._metadata = snapshot
                    self._invalid_symbols.clear()
                    self._refresh = None
                    refresh.set_result(snapshot)
            except BaseException as error:
                with self._metadata_lock:
                    self._refresh = None
                    refresh.set_exception(error)
                raise
        snapshot = refresh.result()
        if not self.metadata_current(snapshot.generation):
            raise ExchangeError("Exchange metadata no longer current")
        return snapshot

    def metadata(self):
        return deepcopy(self._snapshot().records)

    def symbols(self):
        """Metadata presence for startup probes, independent of entry permission."""
        return set(self._snapshot().records)

    def entry_eligible(self, signal: TradeSignal) -> bool:
        return self.entry_rules(signal) is not None

    def entry_rules(self, signal: TradeSignal) -> tuple[Filters, object] | None:
        """Return eligible sizing filters and their authorization generation."""
        if not isinstance(signal.side, Side):
            return None
        return self._symbol_rules(signal.symbol, signal.side)

    def _symbol_rules(self, symbol, entry_side=None):
        snapshot = self._snapshot(symbol)
        row = snapshot.records.get(symbol)
        result = None
        if row is not None:
            try:
                index = _filter_index(row)
                eligible = entry_side is None or _allows_market_entry(row, index, entry_side)
                filters = _parse_filters(index)
            except ExchangeError:
                # The next lookup for this record can recover immediately.
                # A late validator cannot invalidate a newer publication.
                with self._metadata_lock:
                    if self._metadata is snapshot:
                        self._invalid_symbols.add(symbol)
                raise
            if eligible:
                result = filters, snapshot.generation
        if not self.metadata_current(snapshot.generation):
            raise ExchangeError("Exchange metadata expired or replaced during validation")
        return result

    def filters(self, symbol):
        rules = self._symbol_rules(symbol)
        if rules is None:
            raise ExchangeError("Missing symbol filters")
        return rules[0]

    def mark_price(self, symbol):
        data = self._call("futures_mark_price", symbol=symbol)
        _require_symbol(data, symbol, "Mark price")
        price = _remote_decimal(data, "markPrice", "Mark price")
        if price <= 0:
            raise ExchangeError("Invalid mark price")
        return price

    def dual_side(self, *, refresh=False):
        with self._mode_lock:
            if refresh or self._dual is None:
                data = self._call("futures_get_position_mode")
                if not isinstance(data, dict) or not isinstance(data.get("dualSidePosition"), bool):
                    raise ExchangeError("Unknown position mode")
                self._dual = data["dualSidePosition"]
            return self._dual

    def position(self, symbol, *, dual=None):
        # V2 returns explicit zero rows; V3 omits inactive positions. Missing rows
        # remain unknown rather than being guessed flat.
        rows = self._call("futures_position_information", symbol=symbol, version=2)
        _require_symbol_rows(rows, symbol, "Position")
        sides = {}
        for row in rows:
            side = row.get("positionSide")
            if side not in _POSITION_SIDES:
                raise ExchangeError("Position: invalid positionSide")
            if side in sides:
                raise ExchangeError("Position: duplicate positionSide")
            sides[side] = _remote_decimal(row, "positionAmt", "Position")
        if dual is None:
            dual = self.dual_side()
        if dual:
            if sides.keys() != {"LONG", "SHORT"}:
                raise ExchangeError("Position: invalid hedge position sides")
            if sides["LONG"] < 0 or sides["SHORT"] > 0:
                raise ExchangeError("Position: inconsistent hedge position amounts")
            return Position(sides["LONG"], sides["SHORT"].copy_abs())
        if sides.keys() != {"BOTH"}:
            raise ExchangeError("Position: invalid one-way position sides")
        amount = sides["BOTH"]
        return Position(max(amount, Decimal(0)), max(amount.copy_negate(), Decimal(0)))

    def open_orders(self, symbol):
        orders = self._call("futures_get_open_orders", symbol=symbol)
        _require_symbol_rows(orders, symbol, "Open orders")
        conditional = self._call("futures_get_open_algo_orders", symbol=symbol)
        _require_symbol_rows(conditional, symbol, "Open algo orders")
        result = []
        for rows, family, operation in ((orders, "ordinary", "Open orders"),
                                        (conditional, "algo", "Open algo orders")):
            order_ids, client_ids = set(), set()
            for row in rows:
                if family == "algo":
                    if ("orderId" in row or "clientOrderId" in row
                            or ("type" in row and row["type"] != row.get("orderType"))):
                        raise ExchangeError(f"{operation}: conflicting order family fields")
                    row = dict(row, type=row.get("orderType"))
                elif "algoId" in row or "clientAlgoId" in row:
                    raise ExchangeError(f"{operation}: conflicting order family fields")
                _validate_open_order(row, operation)
                identity = _order_identity(row, family, operation)
                if identity.order_id in order_ids or identity.client_id in client_ids:
                    raise ExchangeError(f"{operation}: duplicate order identity")
                order_ids.add(identity.order_id)
                client_ids.add(identity.client_id)
                result.append(dict(row, identity=identity))
        return result

    def leverage(self, symbol, leverage, *, authorize=None):
        method = "futures_change_leverage"
        data = self._call(method, mutation=True, before_request=authorize, symbol=symbol, leverage=leverage)
        _require_symbol(data, symbol, method)
        actual = data.get("leverage")
        if type(actual) is not int or str(actual) != str(leverage):
            raise ExchangeError(f"{method}: missing or mismatched acknowledged leverage")
        return data

    def _order_call(self, method, *, symbol, **kwargs):
        data = self._call(method, symbol=symbol, **kwargs)
        _require_symbol(data, symbol, method)
        actual = data.get("orderId")
        if type(actual) is not int or actual <= 0:
            raise ExchangeError(f"{method}: invalid response orderId")
        if "orderId" in kwargs and str(actual) != str(kwargs["orderId"]):
            raise ExchangeError(f"{method}: mismatched response orderId")
        return data

    def entry(self, intent, *, authorize=None):
        method = "futures_create_order"
        args = dict(side=intent.side, type="MARKET", quantity=intent.quantity,
                    newClientOrderId=intent.client_order_id)
        if intent.position_side != "BOTH":
            args["positionSide"] = intent.position_side
        data = self._order_call(method, symbol=intent.signal.symbol, mutation=True, entry_submission=True,
                                before_request=authorize, **args)
        _validate_entry_snapshot(data, intent, method)
        return data

    def order(self, symbol, order_id, *, intent=None):
        method = "futures_get_order"
        data = self._order_call(method, symbol=symbol, orderId=order_id)
        if intent is None:
            _validate_order_snapshot(data, method)
        else:
            _validate_entry_snapshot(data, intent, method)
        return data

    def entry_order(self, intent):
        method = "futures_get_order"
        data = self._order_call(method, symbol=intent.signal.symbol, origClientOrderId=intent.client_order_id)
        _validate_entry_snapshot(data, intent, method)
        return data

    def cancel_order(self, symbol, order_id, *, intent=None, authorize=None):
        method = "futures_cancel_order"
        data = self._order_call(method, mutation=True, before_request=authorize, symbol=symbol, orderId=order_id)
        if intent is None:
            _validate_order_snapshot(data, method)
        else:
            _validate_entry_snapshot(data, intent, method)
        return data

    def cancel_protection(self, intent, identity, *, authorize=None) -> ProtectionCancellationResponse:
        """Cancel an owned order and classify acknowledgement and evidence independently."""
        if (identity.family != intent.family or identity.client_id != intent.client_id
                or type(identity.order_id) is not int or identity.order_id <= 0):
            raise ValueError("Cancellation identity does not match protection intent")
        symbol = intent.entry.signal.symbol
        if intent.family == "ordinary":
            method = "futures_cancel_order"
            data = self._call(method, mutation=True, before_request=authorize, symbol=symbol,
                              orderId=identity.order_id)
            observation = protection_observation(data, intent, method)
            if (observation.identity != identity
                    or data.get("origClientOrderId", identity.client_id) != identity.client_id
                    or ("cumQty" in data and _remote_decimal(data, "cumQty", method) != observation.executed)):
                raise ExchangeError(f"{method}: invalid cancellation acknowledgement")
            return ProtectionCancellationResponse(observation.status == "CANCELED", ordinary_observation=observation)

        method = "futures_cancel_algo_order"
        # The documented algo cancel has no symbol parameter. Its numeric ID
        # is scoped to a symbol, so send the original application client ID.
        data = self._call(method, mutation=True, before_request=authorize, clientAlgoId=identity.client_id)
        return _algo_cancellation_response(data, intent, identity, method)

    def _submit_protection(self, intent, generation, register, acknowledge, record_outcome, can_submit):
        method = "futures_create_order"
        args = dict(symbol=intent.entry.signal.symbol, side=intent.side, type=intent.order_type)
        if intent.entry.position_side != "BOTH":
            args["positionSide"] = intent.entry.position_side
        if intent.reduce_only:
            args["reduceOnly"] = True
        if intent.quantity is not None:
            args["quantity"] = intent.quantity
        if intent.family == "ordinary":
            args.update(newClientOrderId=intent.client_id, price=intent.price, timeInForce="GTC")
        else:
            args.update(clientAlgoId=intent.client_id, triggerPrice=intent.price, workingType=intent.working_type)
            if intent.close_position:
                args["closePosition"] = True

        # Local preparation happens before registration. After registration, a
        # failed reply or programming error can follow a successful write.
        submission = None

        def register_if_eligible():
            # A write can wait behind another symbol's SDK request. Check
            # eligibility after that wait, immediately before registering it.
            nonlocal submission
            if not can_submit():
                return False
            if not self.metadata_current(generation):
                record_outcome(intent.family, ProtectionPlacementOutcome.PRE_SUBMISSION_FAILURE)
                return False
            # The repair window can close while waiting for the metadata lock.
            if not can_submit():
                return False
            submission = register(intent)
            return True

        outcome = ProtectionPlacementOutcome.AMBIGUOUS
        try:
            data = self._call(method, mutation=True, protection_submission=True,
                              before_request=register_if_eligible, **args)
        except MutationPrevented:
            return None
        except OrderRejected as error:
            submission.state = ProtectionSubmissionState.REJECTED
            outcome = ProtectionPlacementOutcome.REJECTED
            return error.code
        else:
            if submission is not None:
                acknowledge(submission, protection_observation(data, intent, method))
                outcome = ProtectionPlacementOutcome.ACKNOWLEDGED
        finally:
            if submission is not None:
                record_outcome(intent.family, outcome)

    def protection_order(self, intent):
        if intent.family == "ordinary":
            method = "futures_get_order"
            data = self._call(method, symbol=intent.entry.signal.symbol, origClientOrderId=intent.client_id)
        else:
            method = "futures_get_algo_order"
            data = self._call(method, clientAlgoId=intent.client_id)
        return protection_observation(data, intent, method)

    def protect(self, intent, quantity, tp, sl, *, register, acknowledge, record_outcome, recheck_stop, can_submit,
                place_tp=True, place_sl=True):
        if self.config.dry_run:
            raise ExchangeError("Exchange mutation blocked by DRY_RUN")

        def submit(family, target, amount, working_type=None):
            # Each leg (including a quantity fallback) may follow slow SDK
            # operations. Normalize the original values again using fresh rules.
            try:
                rules = self._symbol_rules(intent.signal.symbol)
                if rules is None:
                    raise ExchangeError("Missing protection filters")
            except ExchangeError:
                record_outcome(family, ProtectionPlacementOutcome.PRE_SUBMISSION_FAILURE)
                raise
            filters, generation = rules
            price = filters.price(target)
            submitted_quantity = filters.quantity(amount) if amount is not None else None
            values = [Decimal(price)]
            if submitted_quantity is not None:
                values.append(Decimal(submitted_quantity))
            if any(not value.is_finite() or value <= 0 for value in values):
                record_outcome(family, ProtectionPlacementOutcome.PRE_SUBMISSION_FAILURE)
                return None
            protection = ProtectionIntent(intent, family, f"bfts{uuid4().hex}", price,
                                          submitted_quantity, working_type)
            return self._submit_protection(protection, generation, register, acknowledge, record_outcome, can_submit)

        if place_tp:
            submit("ordinary", tp, quantity)
        if not place_sl or (place_tp and recheck_stop() <= 0):
            return
        if submit("algo", sl, None, self.config.working_type) in _STOP_FALLBACK_CODES:
            quantity = recheck_stop()
            if quantity > 0:
                submit("algo", sl, quantity, self.config.working_type)

    async def stream_updates(self, callback):
        if self.config.dry_run or not self.config.websocket_enabled:
            return
        from binance import AsyncClient
        from .user_stream import futures_user_socket

        client = socket = None
        phase = "startup"
        observed_updates = degraded = False

        async def close_resources():
            # A failed handshake can still leave an initialized socket or session.
            try:
                if socket is not None:
                    await asyncio.wait_for(socket.close(), timeout=_STREAM_CLOSE_TIMEOUT)
            except Exception as error:
                log.error("User-data websocket cleanup failed (%s)", type(error).__name__)
            finally:
                if client is not None:
                    try:
                        await client.close_connection()
                    except Exception as error:
                        log.error("User-data websocket client cleanup failed (%s)", type(error).__name__)

        try:
            # Own the async session before attempting the Futures listen-key request or handshake.
            client = AsyncClient(self.config.binance_api_key, self.config.binance_api_secret,
                                 testnet=self.config.binance_testnet, requests_params={"timeout": 10})
            socket = futures_user_socket(client)
            await socket.connect()
            phase = "receive"
            while True:
                update = await socket.recv()
                if not isinstance(update, dict):
                    continue
                if update.get("e") in ("error", "listenKeyExpired"):
                    if not degraded:
                        log.warning("User-data websocket degraded; REST polling continues")
                    degraded = True
                elif callback(update):
                    if degraded:
                        log.info("User-data websocket delivery recovered; REST polling continues")
                    elif not observed_updates:
                        log.info("User-data websocket updates observed; REST polling continues")
                    observed_updates = True
                    degraded = False
        except Exception as error:
            log.warning("User-data websocket %s failed (%s); protection monitoring uses REST polling only",
                        phase, type(error).__name__)
        finally:
            cleanup = asyncio.create_task(close_resources())
            try:
                await asyncio.shield(cleanup)
            except asyncio.CancelledError:
                await cleanup
                raise

    def close(self):
        with self._request_lock:
            self.client.close_connection()
