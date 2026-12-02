"""Binance transport and exchange precision. No clients are created on import."""
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation, ROUND_DOWN, ROUND_UP, localcontext
import re
import threading
import time

from .models import OrderIdentity, Position


TERMINAL_ORDER_STATUSES = {"FILLED", "CANCELED", "REJECTED", "EXPIRED", "EXPIRED_IN_MATCH"}
_ORDER_STATUSES = TERMINAL_ORDER_STATUSES | {"NEW", "PARTIALLY_FILLED"}
_POSITION_SIDES = ("BOTH", "LONG", "SHORT")
_DECIMAL_TEXT = re.compile(r"[+-]?[0-9]+(?:\.[0-9]+)?")
# Documented new-order rejections. A duplicate client ID or transport/server
# error can leave an order under this identity and is deliberately excluded.
_ENTRY_REJECTION_CODES = {-1102, -1106, -1121, -2010, -2019, -4131}


class ExchangeError(RuntimeError):
    """Remote failure or untrustworthy remote state (never an empty success)."""


class OrderRejected(ExchangeError):
    def __init__(self, code):
        self.code = code
        super().__init__(f"Order rejected (code {code})")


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
    with localcontext() as arithmetic:
        scale = min(original.as_tuple().exponent, executed.as_tuple().exponent)
        arithmetic.prec = max(arithmetic.prec, original.adjusted() - scale + 1)
        remaining = original - executed
    return (time_in_force == "GTC" and limit == price and remaining == quantity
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


class BinanceExchange:
    def __init__(self, client, config):
        self.client = client
        self.config = config
        self._metadata = None
        self._dual = None
        self._cache_lock = threading.RLock()
        self._request_lock = threading.Lock()
        self._websocket = None

    def _call(self, method, *, mutation=False, entry_submission=False, **kwargs):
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
                return getattr(self.client, method)(**kwargs)

        try:
            # Never blindly replay writes after ambiguous network/timeout results.
            return retry_call(request, retryable=retryable, attempts=1 if mutation else 3)
        except BinanceAPIException as error:
            if entry_submission:
                if error.status_code == 400 and error.code in _ENTRY_REJECTION_CODES:
                    raise OrderRejected(error.code) from None
            elif mutation and error.code in {-1106, -4136}:
                raise OrderRejected(error.code) from None
            raise ExchangeError(f"{method} failed ({type(error).__name__})") from None
        except (BinanceOrderException, BinanceRequestException, ConnectionError, Timeout) as error:
            raise ExchangeError(f"{method} failed ({type(error).__name__})") from None

    def metadata(self):
        with self._cache_lock:
            if self._metadata is None:
                data = self._call("futures_exchange_info")
                if not isinstance(data, dict) or not isinstance(data.get("symbols"), list):
                    raise ExchangeError("Invalid exchange metadata")
                if any(not isinstance(row, dict) or not isinstance(row.get("symbol"), str)
                       or not row["symbol"] for row in data["symbols"]):
                    raise ExchangeError("Invalid exchange metadata symbol row")
                self._metadata = {row["symbol"]: row for row in data["symbols"]}
            return self._metadata

    def symbols(self):
        return set(self.metadata())

    def filters(self, symbol):
        rows = self.metadata().get(symbol, {}).get("filters")
        if not isinstance(rows, list) or any(not isinstance(row, dict)
                                             or not isinstance(row.get("filterType"), str) for row in rows):
            raise ExchangeError("Missing or invalid symbol filters")
        filters = {row["filterType"]: row for row in rows}
        lot = filters.get("LOT_SIZE", {})
        minimum = filters.get("MIN_NOTIONAL", filters.get("NOTIONAL", {}))
        notional_field = "notional" if "notional" in minimum else "minNotional"
        operation = "Symbol filters"
        result = Filters(_remote_decimal(filters.get("PRICE_FILTER", {}), "tickSize", operation),
                         _remote_decimal(lot, "stepSize", operation),
                         _remote_decimal(lot, "minQty", operation),
                         _remote_decimal(minimum, notional_field, operation, default="0"))
        if result.tick <= 0 or result.step <= 0 or result.min_qty < 0 or result.min_notional < 0:
            raise ExchangeError("Invalid symbol filter bounds")
        return result

    def mark_price(self, symbol):
        data = self._call("futures_mark_price", symbol=symbol)
        _require_symbol(data, symbol, "Mark price")
        price = _remote_decimal(data, "markPrice", "Mark price")
        if price <= 0:
            raise ExchangeError("Invalid mark price")
        return price

    def dual_side(self, *, refresh=False):
        with self._cache_lock:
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

    def leverage(self, symbol, leverage):
        method = "futures_change_leverage"
        data = self._call(method, mutation=True, symbol=symbol, leverage=leverage)
        _require_symbol(data, symbol, method)
        actual = data.get("leverage")
        if type(actual) is not int or str(actual) != str(leverage):
            raise ExchangeError(f"{method}: missing or mismatched acknowledged leverage")
        return data

    def _order_call(self, method, *, symbol, id_field="orderId", **kwargs):
        data = self._call(method, symbol=symbol, **kwargs)
        _require_symbol(data, symbol, method)
        actual = data.get(id_field)
        if type(actual) is not int or actual <= 0:
            raise ExchangeError(f"{method}: invalid response {id_field}")
        if "orderId" in kwargs and str(actual) != str(kwargs["orderId"]):
            raise ExchangeError(f"{method}: mismatched response orderId")
        return data

    def entry(self, intent):
        method = "futures_create_order"
        args = dict(side=intent.side, type="MARKET", quantity=intent.quantity,
                    newClientOrderId=intent.client_order_id)
        if intent.position_side != "BOTH":
            args["positionSide"] = intent.position_side
        data = self._order_call(method, symbol=intent.signal.symbol, mutation=True, entry_submission=True, **args)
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

    def cancel_order(self, symbol, order_id, *, intent=None):
        method = "futures_cancel_order"
        data = self._order_call(method, mutation=True, symbol=symbol, orderId=order_id)
        if intent is None:
            _validate_order_snapshot(data, method)
        else:
            _validate_entry_snapshot(data, intent, method)
        return data

    def cancel_all(self, symbol):
        for method in ("futures_cancel_all_open_orders", "futures_cancel_all_algo_open_orders"):
            data = self._call(method, mutation=True, symbol=symbol)
            # The successful bulk-cancel response contains a code but no symbol or order ID.
            if not isinstance(data, dict) or type(data.get("code")) is not int or data["code"] != 200:
                raise ExchangeError(f"{method}: invalid cancellation acknowledgement")

    def _submit_protection(self, family, position_side, submission_unknown, **args):
        method = "futures_create_order"
        id_field, type_field = ("orderId", "type") if family == "ordinary" else ("algoId", "orderType")
        try:
            data = self._order_call(method, mutation=True, id_field=id_field, **args)
            if (data.get("side") != args["side"] or data.get("positionSide") != position_side
                    or data.get(type_field) != args["type"]):
                raise ExchangeError(f"{method}: response does not match protection intent")
            return _order_identity(data, family, method)
        except OrderRejected:
            raise
        except Exception:
            # A failed response or local error may follow an accepted write.
            submission_unknown(family)
            raise

    def protect(self, intent, quantity, tp, sl, *, acknowledge, recheck_stop, submission_unknown,
                place_tp=True, place_sl=True):
        filters = self.filters(intent.signal.symbol)
        args = dict(symbol=intent.signal.symbol, side="SELL" if intent.side == "BUY" else "BUY")
        position_side = intent.position_side
        if position_side != "BOTH":
            args["positionSide"] = position_side
        else:
            args["reduceOnly"] = True
        if place_tp:
            acknowledge(self._submit_protection("ordinary", position_side, submission_unknown,
                                                **args, type="LIMIT", timeInForce="GTC",
                                                price=filters.price(tp), quantity=filters.quantity(quantity)))
        if not place_sl or (place_tp and recheck_stop() <= 0):
            return
        # closePosition works in both modes; reduceOnly is forbidden in hedge mode.
        args.pop("reduceOnly", None)
        args.update(type="STOP_MARKET", stopPrice=filters.price(sl), workingType=self.config.working_type)
        try:
            identity = self._submit_protection("algo", position_side, submission_unknown, **args, closePosition=True)
        except OrderRejected:
            # Only an explicit incompatible-parameter rejection permits a quantity fallback.
            quantity = recheck_stop()
            if quantity <= 0:
                return
            if position_side == "BOTH":
                args["reduceOnly"] = True
            identity = self._submit_protection("algo", position_side, submission_unknown, **args,
                                               quantity=filters.quantity(quantity))
        acknowledge(identity)

    def start_stream(self, callback):
        if self.config.dry_run or not self.config.websocket_enabled:
            return
        from binance import ThreadedWebsocketManager
        self._websocket = ThreadedWebsocketManager(api_key=self.config.binance_api_key,
                                                   api_secret=self.config.binance_api_secret,
                                                   testnet=self.config.binance_testnet)
        self._websocket.start()
        self._websocket.start_futures_user_socket(callback=callback)

    def close(self):
        try:
            if self._websocket:
                self._websocket.stop()
                self._websocket.join(timeout=10)
        finally:
            with self._request_lock:
                self.client.close_connection()
