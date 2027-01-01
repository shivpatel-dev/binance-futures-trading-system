from decimal import Decimal
from itertools import permutations
import pytest
from binance_bot.models import EntryMode, Side
from binance_bot.signal_parser import parse_signal


@pytest.mark.parametrize("text,side,symbol,mode,bounds,tp,sl", [
    ("Long Setup #PEOPLEUSDT Entry: 0.01-0.02 TP: 0.03 SL: 0.009",
     Side.LONG, "PEOPLEUSDT", EntryMode.RANGE, ("0.01", "0.02"), "0.03", "0.009"),
    ("Short Setup: BTCUSDT | Entry: CMP | SL 111000 | TP 99000",
     Side.SHORT, "BTCUSDT", EntryMode.CMP, None, "99000", "111000"),
    ("Coin: #BNBUSDT Long Entry 1140–1165 SL 1110 TP 1180",
     Side.LONG, "BNBUSDT", EntryMode.RANGE, ("1140", "1165"), "1180", "1110"),
    ("Long Set-Up people/usdt Entry 0.01",
     Side.LONG, "PEOPLEUSDT", EntryMode.SINGLE, ("0.01", "0.01"), None, None),
    ("Long Set-Up people/usdt entry 2–1",
     Side.LONG, "PEOPLEUSDT", EntryMode.RANGE, ("1", "2"), None, None),
    ("long setp people-usdt entry 1.25",
     Side.LONG, "PEOPLEUSDT", EntryMode.SINGLE, ("1.25", "1.25"), None, None),
    ("Entry 100-110\nCoin: btc usd\nSHORT",
     Side.SHORT, "BTCUSDT", EntryMode.RANGE, ("100", "110"), None, None),
    ("long BTCUSDT entry $100,000-$101,000",
     Side.LONG, "BTCUSDT", EntryMode.RANGE, ("100000", "101000"), None, None),
    ("Stop Loss At 90$\nTargets: $120.25, 125, 130\nEntry Zone: 110 — $100\n#btc / usd\nEnter Long",
     Side.LONG, "BTCUSDT", EntryMode.RANGE, ("100", "110"), "120.25", "90"),
    ("Take Profits 1.2,1.3 | Short Set Up | Coin #1000pepe-usdt | Entries: CMP",
     Side.SHORT, "1000PEPEUSDT", EntryMode.CMP, None, "1.2", None),
    ("Stop at 120 Entry Range 101 – 99 BTCUSDT Short",
     Side.SHORT, "BTCUSDT", EntryMode.RANGE, ("99", "101"), None, "120"),
    ("Long Setup:BTCUSDT Entry:100",
     Side.LONG, "BTCUSDT", EntryMode.SINGLE, ("100", "100"), None, None),
    ("Long SETUP/USDT Entry 100",
     Side.LONG, "SETUPUSDT", EntryMode.SINGLE, ("100", "100"), None, None),
    ("Long Entry 100 TP 110 120 USD USDT",
     Side.LONG, "USDUSDT", EntryMode.SINGLE, ("100", "100"), "110", None),
    ("Short Setup USD USDT Entry 100",
     Side.SHORT, "USDUSDT", EntryMode.SINGLE, ("100", "100"), None, None),
])
def test_supported_formats(text, side, symbol, mode, bounds, tp, sl):
    signal = parse_signal(text)
    assert signal is not None
    assert (signal.side, signal.symbol, signal.mode) == (side, symbol, mode)
    assert signal.bounds == (tuple(map(Decimal, bounds)) if bounds else None)
    assert signal.tp == (Decimal(tp) if tp else None)
    assert signal.sl == (Decimal(sl) if sl else None)


@pytest.mark.parametrize("label", ["Entry", "EntryZone", "Entry Range", "Entries",
                                    "Buy Between", "Buy Range", "CMP"])
def test_entry_aliases(label):
    signal = parse_signal(f"long BTCUSDT {label}: 100")
    assert signal.mode is EntryMode.SINGLE and signal.bounds == (100, 100)


@pytest.mark.parametrize("targets", ["110 120 130", "110-120-130", "110, 120, 130",
                                      "110\n120\n130", "$110, $120 - 130$"])
def test_first_target_retained(targets):
    signal = parse_signal(f"long BTCUSDT entry 100 TPs {targets} SL 90")
    assert signal.tp == 110 and signal.sl == 90


def test_comma_separated_target_is_not_truncated():
    signal = parse_signal("long BTCUSDT entry 100,000 TP 110,000 SL 90,000")
    assert signal.tp == 110000 and signal.sl == 90000


def test_prices_do_not_pass_through_float_or_round_to_context_precision():
    price = "0.12345678901234567890123456789"
    signal = parse_signal(f"long BTCUSDT entry {price} SL {price} TP {price} 1")
    assert signal.bounds == (Decimal(price), Decimal(price))
    assert signal.tp == signal.sl == Decimal(price)


@pytest.mark.parametrize("symbol,expected", [
    ("123-USDT", "123USDT"), ("123 / usd", "123USDT"), ("123 - UsD", "123USDT"),
    ("#123USDT", "123USDT"), ("Coin: 123 USD", "123USDT"), ("Coin 123USD", "123USDT"),
    ("1INCHUSDT", "1INCHUSDT"), ("1000pepeusdt", "1000PEPEUSDT"), ("USDCUSDT", "USDCUSDT"),
    ("SETUP/USDT", "SETUPUSDT"), ("SETUPUSDT", "SETUPUSDT"),
    ("Setup-USD", "SETUPUSDT"), ("SETUP USDT", "SETUPUSDT"), ("Setp/USD", "SETPUSDT"),
    ("USD USDT", "USDUSDT"), ("USD/USDT", "USDUSDT"), ("usdt - usd", "USDTUSDT"),
])
def test_symbol_and_targets_in_any_order(symbol, expected):
    for targets in ("TP 110", "TP 110 120"):
        for fields in permutations(("Long", symbol, "Entry CMP", targets)):
            for separator in (" ", "\n", " | ", ";"):
                text = separator.join(fields)
                signal = parse_signal(text)
                assert signal is not None, text
                assert (signal.symbol, signal.side, signal.mode, signal.tp) == (
                    expected, Side.LONG, EntryMode.CMP, 110
                ), text


@pytest.mark.parametrize("text", [
    "Long SETUP/USDT BTCUSDT Entry 100", "Long SETUP/USDT Short Entry 100",
    "Short LongSetup/USD Entry 100", "Long ShortSetp-USD Entry 100",
    "Long Entry 100 TP 110 120 USD", "Long Entry 100 TP 110 120USD",
    "Long Entry 100 TP 110 0 USD USDT", "Long Entry 100 TP 110 $120$ USD USDT",
    "Long BTCUSDT Entry 100 TP 110 120 USD USDT",
])
def test_symbol_boundaries_do_not_hide_invalid_fields(text):
    assert parse_signal(text) is None


@pytest.mark.parametrize("symbol", ["110USD", "110 USD", "110USDT", "110 usdt"])
def test_bare_numeric_symbols_are_ambiguous_in_any_order(symbol):
    for fields in permutations(("Long", symbol, "Entry 100", "TP 110", "SL 90")):
        for separator in (" ", "\n", " | ", ";"):
            text = separator.join(fields)
            assert parse_signal(text) is None, text


@pytest.mark.parametrize("text", [
    "Long BTCUſDT Entry CMP", "Long ſOLUSDT Entry CMP", "Long 1ıNCHUSDT Entry CMP",
    "Long 1İNCHUSDT Entry CMP", "Long KSMUSDT Entry CMP", "ſhort BTCUSDT Entry CMP",
    "Long Coın: BTCUSDT Entry 1", "Long BTCUSDT Entrıes 1",
    "Long BTCUSDT Entry CMP TaKe Profit 110", "Long BTCUSDT Entry CMP ſL 90",
])
def test_non_ascii_case_folding_cannot_form_symbols_or_keywords(text):
    assert parse_signal(text) is None


@pytest.mark.parametrize("dash", ["-", "–", "—"])
def test_one_currency_marker_per_price_preserves_precision_and_unicode_spacing(dash):
    price = "1,234.12345678901234567890123456789"
    text = (f"sHoRt\u00a0CoIn:\u2003#1inch/usd\nEnTrY ${price} {dash} 1,200$ "
            f"tP {price}$, $1,100 1,000$ sL ${price}")
    signal = parse_signal(text)
    exact = Decimal(price.replace(",", ""))
    assert signal.symbol == "1INCHUSDT" and signal.side == Side.SHORT
    assert signal.mode == EntryMode.RANGE and signal.bounds == (1200, exact)
    assert signal.tp == signal.sl == exact


@pytest.mark.parametrize("text", ["", "hello world", "BTCUSDT Entry 100", "Long Entry 100", "Long Setup #PEOPLEUSDT", "long BTCUSDT Entry bananas", "long BTCUSDT entry 0"])
def test_rejects_incomplete(text):
    assert parse_signal(text) is None


@pytest.mark.parametrize("field", [
    "Entry -100", "Entry-100", "Entry - 100", "Entry: +100", "Entry −100", "Entry $-100",
    "Entry 1e3", "Entry 1E-3", "Entry 100-", "Entry 12.3.4", "Entry 1,00", "Entry 100USD",
    "Entry 100-110-120", "Entry 100-1e3", "Entry 100--110", "Entry 100 110", "reentry 100",
    "Entry 1,0000", "Entry 1234,500", "Entry 1,,000", "Entry 1,000,12", "Entry .1",
    "Entry $100$", "Entry $100$-110", "Entry 100–$110$", "Entry $1,000.25$",
    "Entry 100.", "Entry 1_000", "Entry 100%", "Entry $$100", "Entry 100$$", "Entry 0.0",
    "Entry NaN", "Entry Infinity", "Entry 0–1", "Entry 10 — 0", "Entry 1 - -2", "Entry 1 –",
    "Entry 1—2.3.4", "Entry 1-2USD", "Entry 1-2 3", "Entry 1/2", "Entry 100, 110",
    "Entry CMP-110", "Entry CMP 110", "Entry 110 CMP", "Entry CMP.1", "Entry 100- CMP",
    "Entry -100 CMP 110", "Entry 1e3 Entry CMP", "Entry bananas CMP: 100", "Entry: CMP: 100",
    "Entry100", "EntriesExtra 100", "Entry Zon 100", "Buy Betwee 100", "preCMP 100", "CMP CMP",
])
def test_invalid_entry_in_any_order(field):
    for text in (f"Long BTCUSDT {field}", f"BTCUSDT Long {field}", f"{field}\nBTCUSDT\nLong"):
        assert parse_signal(text) is None, text


@pytest.mark.parametrize("text", [
    "Long BTCUSDT canceled\nShort ETHUSDT Entry CMP",
    "Long BTCUSDT Entry CMP\nShort ETHUSDT Entry 200",
    "Long BTCUSDT Entry CMP\nLong BTCUSDT Entry CMP",
    "Long BTCUSDT Entry 100\nLong BTC/USD Entry 200",
    "Long BTCUSDT\nETHUSDT Entry 100", "Long BTCUSDT Short Entry CMP",
    "Long Short USD Entry 1", "Short LONG-USD Entry 100",
    "Entry 1 Short BTCUSDT LONG", "Long BTCUSDT Entry 100 Entry 100",
    "Long BTCUSDT Entry 100 Buy Range 90-110", "Entry CMP Long BTCUSDT CMP 110",
    "Long BTCUSDT Entry CMP Entry", "Long BTCUSDT Entry 100 TP 110 Target 120",
    "SL 90 Long BTCUSDT Entry 100 Stop Loss 80", "Prolong BTCUSDT Entry 1",
    "Longer Setup BTCUSDT Entry 1", "Long BTCUSDTxyz Entry 1", "Long Coin: Entry 1",
    "Long BTCUSDT Entry CMP CANCEL", "Canceled Long BTCUSDT Entry CMP",
    "Long BTCUSDT\nCaNcElLeD\nEntry 1", "Long Cancel/USD Entry 1",
])
def test_rejects_ambiguous_cancelled_or_incomplete_setups(text):
    assert parse_signal(text) is None


@pytest.mark.parametrize("field", [
    "TP", "SL:", "TP -110", "SL-90", "TP +110", "SL 0", "TP 0", "SL NaN",
    "TP $110$", "SL $90$", "TP 110 $120$", "TP 110, $120$, 130", "TP 110-120-$130$",
    "TP 110abc", "SL 90.1.2", "TP 1,00", "SL 1,00", "TP 1e3", "SL 90%", "SL 90 80",
    "SL 90-80", "TP 110-", "TP 110,", "TP 110 0", "TP 110, -120", "TP 110--120", "TP 110 -120",
    "TP 110, 120USD", "Targets 110 1e3", "TP 110-120.1.2", "TP1: 110", "TP 1: 110",
    "Target 1) 110", "TP1 110 TP2 120", "SL1: 90", "Stop Loss at", "TP CMP",
])
def test_invalid_metadata_invalidates_whole_signal(field):
    for text in (f"Long BTCUSDT Entry CMP {field}", f"{field}\nEntry 100 BTCUSDT Long"):
        assert parse_signal(text) is None, text


def test_long_malformed_messages():
    for tail in ("Entry " + "1,000" + ",000" * 5000 + ",00",
                 "Entry 100 TP " + "110 " * 5000 + "120x",
                 "Entry CMP TP " + "110 " * 5000 + "$120$",
                 "Entry CMP TP 110 " + "1" * 50000 + "-USDX",
                 "Entry 1 " * 5000, "Entry " + " " * 50000 + "-"):
        assert parse_signal("Long BTCUSDT " + tail) is None
