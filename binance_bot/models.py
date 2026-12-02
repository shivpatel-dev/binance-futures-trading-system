from dataclasses import dataclass, field
from decimal import Decimal
from enum import Enum


class Side(str, Enum):
    LONG = "LONG"
    SHORT = "SHORT"


class EntryMode(str, Enum):
    CMP = "CMP"
    RANGE = "RANGE"
    SINGLE = "SINGLE"


@dataclass(frozen=True)
class TradeSignal:
    symbol: str
    side: Side
    mode: EntryMode
    bounds: tuple[Decimal, Decimal] | None = None
    tp: Decimal | None = None
    sl: Decimal | None = None


@dataclass(frozen=True)
class Position:
    long: Decimal
    short: Decimal

    @property
    def flat(self) -> bool:
        return self.long == 0 and self.short == 0

    def quantity(self, side: Side) -> Decimal:
        return self.long if side == Side.LONG else self.short


@dataclass(frozen=True)
class EntryIntent:
    signal: TradeSignal
    client_order_id: str
    quantity: str
    position_side: str

    @property
    def side(self) -> str:
        return "BUY" if self.signal.side == Side.LONG else "SELL"


class EntryState(Enum):
    RESERVED = "reserved"
    UNCERTAIN = "uncertain"
    CONFIRMED = "confirmed"
    NO_FILL = "no_fill"


@dataclass(frozen=True)
class OrderIdentity:
    family: str
    order_id: int
    client_id: str


@dataclass
class ActiveOrder:
    signal: TradeSignal
    order_id: int | None
    filled: Decimal = Decimal(0)
    average: Decimal = Decimal(0)
    protection_until: float = 0
    intent: EntryIntent | None = None
    entry_state: EntryState = EntryState.CONFIRMED
    lookup_attempts: int = 0
    next_lookup_at: float = 0
    cleanup_alerted: bool = False
    observed_quantity: Decimal = Decimal(0)
    observed_average: Decimal = Decimal(0)
    observed_status: str | None = None
    terminal_fill_ready: bool = False
    cancel_attempts: int = 0
    next_cancel_at: float = 0
    reconcile_attempts: int = 0
    next_reconcile_at: float = 0
    remaining_exposure: Decimal | None = None
    ownership_conflict: str | None = None
    protection_identities: dict[tuple[str, int], OrderIdentity] = field(default_factory=dict)
    unresolved_protection: set[OrderIdentity] = field(default_factory=set)
    unknown_protection_family: str | None = None
