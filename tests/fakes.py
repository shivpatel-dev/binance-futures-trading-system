from decimal import Decimal as D
from binance_bot.exchange import ExchangeError, Filters, MutationPrevented, protection_observation
from binance_bot.models import (
    OrderIdentity, Position, ProtectionCancellationResponse, ProtectionIntent, ProtectionPlacementOutcome,
)


def protection_response(args, order_id, client_id=None):
    fields = dict(symbol=args["symbol"], side=args["side"], positionSide=args.get("positionSide", "BOTH"),
                  reduceOnly=args.get("reduceOnly", False), closePosition=args.get("closePosition", False))
    if args["type"] == "LIMIT":
        return dict(fields, orderId=order_id, clientOrderId=client_id or args["newClientOrderId"],
                    type="LIMIT", origType="LIMIT",
                    price=args["price"], origQty=args["quantity"], executedQty="0", status="NEW",
                    timeInForce=args["timeInForce"], goodTillDate=0)
    return dict(fields, algoId=order_id, clientAlgoId=client_id or args["clientAlgoId"],
                algoType="CONDITIONAL", orderType="STOP_MARKET",
                algoStatus="NEW", triggerPrice=args["triggerPrice"], workingType=args["workingType"],
                priceProtect=False, quantity=args.get("quantity", "0"), actualOrderId="", triggerTime=0)


class FakeExchange:
    def __init__(self):
        self.created, self.protections, self.cancellations = [], [], []
        self.orders = []
        self.terminal_protection = {}
        self.snapshot = Position(D(0), D(0))
        self.fill = dict(orderId=1, status="FILLED", executedQty="5", avgPrice="110")
        self.position_error = self.orders_error = None
        self.marks = [D("100")]

    def filters(self, symbol):
        return Filters(D("0.01"), D("0.001"), D("0.001"), D("5"))

    def entry_eligible(self, signal):
        return signal.symbol in {"BTCUSDT", "ETHUSDT"}

    def entry_rules(self, signal):
        if self.entry_eligible(signal):
            return self.filters(signal.symbol), self

    def metadata_current(self, generation):
        return generation is self

    def mark_price(self, symbol):
        return self.marks.pop(0) if len(self.marks) > 1 else self.marks[0]

    def dual_side(self, *, refresh=False):
        return False

    def position(self, symbol, *, dual=None):
        if self.position_error:
            raise self.position_error
        return self.snapshot

    def open_orders(self, symbol):
        if self.orders_error:
            raise self.orders_error
        return list(self.orders)

    @staticmethod
    def _authorize(authorize):
        if authorize is not None and not authorize():
            raise MutationPrevented("Synthetic mutation prevented")

    def leverage(self, symbol, leverage, *, authorize=None):
        self._authorize(authorize)
        self.created.append(("leverage", leverage))

    def entry(self, intent, *, authorize=None):
        self._authorize(authorize)
        self.created.append(("entry", intent.quantity))
        self.snapshot = Position(D(5), D(0)) if intent.side == "BUY" else Position(D(0), D(5))
        return dict(orderId=1, status="NEW", executedQty="0")

    def order(self, symbol, order_id, *, intent=None):
        return self.fill.copy()

    def cancel_order(self, symbol, order_id, *, intent=None, authorize=None):
        self._authorize(authorize)
        self.fill["status"] = "CANCELED"
        self.cancellations.append(order_id)
        quantity = D(self.fill["executedQty"])
        self.snapshot = Position(quantity, D(0)) if intent.side == "BUY" else Position(D(0), quantity)
        return self.fill.copy()

    def cancel_protection(self, intent, identity, *, authorize=None):
        self._authorize(authorize)
        self.cancellations.append(identity)
        order = next(row for row in self.orders if row["identity"] == identity)
        self.retire_protection(order)
        observation = self.protection_order(intent) if identity.family == "ordinary" else None
        return ProtectionCancellationResponse(True, ordinary_observation=observation)

    def retire_protection(self, order):
        identity = order["identity"]
        status_field = "status" if identity.family == "ordinary" else "algoStatus"
        self.terminal_protection[identity.client_id] = dict(order, **{status_field: "CANCELED"})
        self.orders.remove(order)

    def protection_order(self, intent):
        order = self.terminal_protection.get(intent.client_id)
        if order is None:
            raise ExchangeError("Synthetic order not found")
        return protection_observation(order, intent, "Synthetic lookup")

    def protect(self, intent, quantity, tp, sl, *, register, acknowledge, record_outcome, recheck_stop, can_submit,
                place_tp=True, place_sl=True):
        self.protections.append((quantity, tp, sl, place_tp, place_sl))
        side = "SELL" if intent.side == "BUY" else "BUY"
        common = dict(symbol=intent.signal.symbol, side=side, positionSide=intent.position_side)
        filters = self.filters(intent.signal.symbol)
        if place_tp and can_submit():
            identity = OrderIdentity("ordinary", len(self.protections) + 1, f"tp-{len(self.protections)}")
            args = dict(common, type="LIMIT", timeInForce="GTC", price=filters.price(tp),
                        quantity=filters.quantity(quantity), reduceOnly=intent.position_side == "BOTH")
            submission = register(ProtectionIntent(intent, "ordinary", identity.client_id,
                                                    args["price"], args["quantity"]))
            row = protection_response(args, identity.order_id, identity.client_id)
            self.orders.append(dict(row, identity=identity))
            acknowledge(submission, protection_observation(row, submission.intent, "Synthetic acknowledgement"))
            record_outcome("ordinary", ProtectionPlacementOutcome.ACKNOWLEDGED)
        if place_sl and (not place_tp or recheck_stop() > 0) and can_submit():
            identity = OrderIdentity("algo", len(self.protections) + 1, f"sl-{len(self.protections)}")
            args = dict(common, type="STOP_MARKET", triggerPrice=filters.price(sl), workingType="MARK_PRICE",
                        closePosition=True)
            submission = register(ProtectionIntent(intent, "algo", identity.client_id,
                                                    args["triggerPrice"], None, args["workingType"]))
            row = protection_response(args, identity.order_id, identity.client_id)
            self.orders.append(dict(row, type="STOP_MARKET", identity=identity))
            acknowledge(submission, protection_observation(row, submission.intent, "Synthetic acknowledgement"))
            record_outcome("algo", ProtectionPlacementOutcome.ACKNOWLEDGED)
