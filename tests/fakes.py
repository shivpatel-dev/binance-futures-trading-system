from decimal import Decimal as D
from binance_bot.exchange import Filters
from binance_bot.models import OrderIdentity, Position


def protection_response(args, order_id, client_id):
    fields = dict(symbol=args["symbol"], side=args["side"], positionSide=args.get("positionSide", "BOTH"),
                  reduceOnly=args.get("reduceOnly", False), closePosition=args.get("closePosition", False))
    if args["type"] == "LIMIT":
        return dict(fields, orderId=order_id, clientOrderId=client_id, type="LIMIT", origType="LIMIT",
                    price=args["price"], origQty=args["quantity"], executedQty="0", status="NEW",
                    timeInForce=args["timeInForce"], goodTillDate=0)
    return dict(fields, algoId=order_id, clientAlgoId=client_id, algoType="CONDITIONAL", orderType="STOP_MARKET",
                algoStatus="NEW", triggerPrice=args["stopPrice"], workingType=args["workingType"],
                priceProtect=False, quantity=args.get("quantity", "0"), actualOrderId="", triggerTime=0)


class FakeExchange:
    def __init__(self):
        self.created, self.protections, self.cancellations = [], [], []
        self.orders = []
        self.snapshot = Position(D(0), D(0))
        self.fill = dict(orderId=1, status="FILLED", executedQty="5", avgPrice="110")
        self.position_error = self.orders_error = None
        self.marks = [D("100")]

    def filters(self, symbol):
        return Filters(D("0.01"), D("0.001"), D("0.001"), D("5"))

    def symbols(self):
        return {"BTCUSDT"}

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

    def leverage(self, symbol, leverage):
        self.created.append(("leverage", leverage))

    def entry(self, intent):
        self.created.append(("entry", intent.quantity))
        self.snapshot = Position(D(5), D(0)) if intent.side == "BUY" else Position(D(0), D(5))
        return dict(orderId=1, status="NEW", executedQty="0")

    def order(self, symbol, order_id, *, intent=None):
        return self.fill.copy()

    def cancel_order(self, symbol, order_id, *, intent=None):
        self.fill["status"] = "CANCELED"
        self.cancellations.append(order_id)
        quantity = D(self.fill["executedQty"])
        self.snapshot = Position(quantity, D(0)) if intent.side == "BUY" else Position(D(0), quantity)
        return self.fill.copy()

    def cancel_all(self, symbol):
        self.cancellations.append(symbol)

    def protect(self, intent, quantity, tp, sl, *, acknowledge, recheck_stop, submission_unknown,
                place_tp=True, place_sl=True):
        self.protections.append((quantity, tp, sl, place_tp, place_sl))
        side = "SELL" if intent.side == "BUY" else "BUY"
        common = dict(symbol=intent.signal.symbol, side=side, positionSide=intent.position_side)
        filters = self.filters(intent.signal.symbol)
        if place_tp:
            identity = OrderIdentity("ordinary", len(self.protections) + 1, f"tp-{len(self.protections)}")
            args = dict(common, type="LIMIT", timeInForce="GTC", price=filters.price(tp),
                        quantity=filters.quantity(quantity), reduceOnly=intent.position_side == "BOTH")
            self.orders.append(dict(protection_response(args, identity.order_id, identity.client_id),
                                    identity=identity))
            acknowledge(identity)
        if place_sl and (not place_tp or recheck_stop() > 0):
            identity = OrderIdentity("algo", len(self.protections) + 1, f"sl-{len(self.protections)}")
            args = dict(common, type="STOP_MARKET", stopPrice=filters.price(sl), workingType="MARK_PRICE",
                        closePosition=True)
            self.orders.append(dict(protection_response(args, identity.order_id, identity.client_id),
                                    type="STOP_MARKET", identity=identity))
            acknowledge(identity)
