from decimal import Decimal as D
from binance_bot.exchange import Filters
from binance_bot.models import OrderIdentity, Position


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

    def protect(self, intent, quantity, tp, sl, *, acknowledge, recheck_stop, place_tp=True, place_sl=True):
        self.protections.append((quantity, tp, sl, place_tp, place_sl))
        side = "SELL" if intent.side == "BUY" else "BUY"
        if place_tp:
            identity = OrderIdentity("ordinary", len(self.protections) + 1, f"tp-{len(self.protections)}")
            self.orders.append(dict(type="LIMIT", side=side, positionSide=intent.position_side,
                                    price=str(tp), identity=identity))
            acknowledge(identity)
        if place_sl and (not place_tp or recheck_stop() > 0):
            identity = OrderIdentity("algo", len(self.protections) + 1, f"sl-{len(self.protections)}")
            self.orders.append(dict(type="STOP_MARKET", side=side, positionSide=intent.position_side,
                                    stopPrice=str(sl), identity=identity))
            acknowledge(identity)
