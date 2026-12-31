"""Parse one complete trading setup, with fields in any order."""
import re
from decimal import Decimal

from .models import EntryMode, Side, TradeSignal


_DECIMAL = r"(?:[0-9]{1,3}(?:,[0-9]{3})+|[0-9]+)(?:\.[0-9]+)?"
_PRICE = rf"(?:[$]{_DECIMAL}|{_DECIMAL}[$]?)"
_VALUE_SEP = r"(?:\s*:\s*|\s+)"
_DASH = r"[-–—]"
# Keep Unicode whitespace and range dashes, but exclude non-ASCII letters
# before case-insensitive matching can fold them into a symbol or keyword.
_UNSUPPORTED_CHAR = re.compile(r"[^\x00-\x7f\s–—]")
_CANCEL = re.compile(r"\bcancel(?:led|ed)?\b", re.I)
_FIELD_SEP = re.compile(r"[\s|;]+")
_SIDE_SEP = re.compile(r"\s*:\s*|[\s|;]+")
_QUOTE = r"\s*(?:[/-]\s*)?USDT?(?=$|[\s|;])"
# A following quote belongs to the preceding base unless it starts a
# complete symbol of its own, as in "Setup USD USDT" or "TP 110 120 USD USDT".
_FINAL_QUOTE = rf"{_QUOTE}(?!{_QUOTE})"
_BARE_NUMERIC_SYMBOL = re.compile(r"[0-9]+\s*USDT?", re.I)

# Match only at the current field boundary. Capture the value under its
# canonical name so aliases cannot bypass duplicate detection.
_FIELD = re.compile(
    rf"""
    (?:enter\s+)?(?P<side>long|short)
      # Only a separate SETUP or SETP token can start the next symbol.
      (?:(?!\s+set(?:up|p){_FINAL_QUOTE})\s*set(?:[-\s]?up|-?p))?\b
    | (?:coin(?:\s*[:-]\s*|\s+))?\#?(?P<base>[A-Z0-9]{{2,}}){_QUOTE}
    | (?:entry(?:\s*(?:zone|range))?|entries|buy\s*(?:between|range)
         |cmp(?={_VALUE_SEP}\$?[0-9]))
      {_VALUE_SEP}(?P<entry>CMP|{_PRICE}(?:\s*{_DASH}\s*{_PRICE})?)
    | (?:tps?|targets?|take\s*profits?){_VALUE_SEP}(?P<tp>{_PRICE})
    | (?:sl|stop(?:\s*loss)?(?:\s*at)?){_VALUE_SEP}(?P<sl>{_PRICE})
    """, re.I | re.X,
)

# Leave a complete symbol such as 123-USDT for the field parser. Otherwise
# the list would consume 123 as a target and treat "-" as a list separator.
_NEXT_TARGET = re.compile(
    rf"(\s*,\s*|-\s*|\s+-\s+|\s+)({_PRICE})(?!{_FINAL_QUOTE})(?=$|[\s,|;-])", re.I,
)


def _number(raw: str) -> Decimal:
    return Decimal(raw.replace(",", "").strip("$"))


def _targets_end(text: str, pos: int, previous: str) -> int | None:
    while match := _NEXT_TARGET.match(text, pos):
        separator, target = match.groups()
        # A tight comma between integer digits belongs to thousands grouping.
        # Never salvage a malformed group by treating it as another target.
        if (separator == "," and "." not in previous
                and not previous.endswith("$") and not target.startswith("$")):
            return None
        if _number(target) <= 0:
            return None
        previous, pos = target, match.end()
    return pos


def parse_signal(text: str) -> TradeSignal | None:
    """Reject the entire message on an invalid, repeated or unconsumed field."""
    if not text or _UNSUPPORTED_CHAR.search(text) or _CANCEL.search(text):
        return None

    text = text.strip()
    fields = {}
    pos = 0
    while pos < len(text):
        match = _FIELD.match(text, pos)
        if not match or match.lastgroup in fields:
            return None
        name = match.lastgroup
        # A digits-only base needs Coin, #, / or - to distinguish it from
        # another price with a currency suffix, regardless of field order.
        if name == "base" and _BARE_NUMERIC_SYMBOL.fullmatch(match[0]):
            return None
        fields[name] = match[name]
        pos = match.end()
        if name == "tp":
            pos = _targets_end(text, pos, match[name])
            if pos is None:
                return None
        if pos == len(text):
            break
        separator = (_SIDE_SEP if name == "side" else _FIELD_SEP).match(text, pos)
        if not separator or separator.end() == len(text):
            return None
        pos = separator.end()

    if not {"side", "base", "entry"} <= fields.keys():
        return None

    entry = fields["entry"]
    bounds = None
    if entry.upper() == "CMP":
        mode = EntryMode.CMP
    else:
        prices = [_number(part.strip()) for part in re.split(_DASH, entry)]
        if min(prices) <= 0:
            return None
        mode = EntryMode.SINGLE if len(prices) == 1 else EntryMode.RANGE
        bounds = (min(prices), max(prices))

    tp = _number(fields["tp"]) if "tp" in fields else None
    sl = _number(fields["sl"]) if "sl" in fields else None
    if (tp is not None and tp <= 0) or (sl is not None and sl <= 0):
        return None
    return TradeSignal(fields["base"].upper() + "USDT", Side(fields["side"].upper()),
                       mode, bounds, tp, sl)
