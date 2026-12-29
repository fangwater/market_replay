#!/usr/bin/env python3
"""Corporate-action factors of the RAW US-stock universe, one security at a time.

Yahoo's daily chart is authoritative for price factors (dividends from the jump of
Adj Close / Close across the ex-date, splits from the split ratio). The purchased LSEG
COR-STND file supplies the share-volume treatment and must agree with Yahoo up to the
day that file was extracted; later rows in it are only announcements and are ignored.

Anything that cannot be explained raises ``Blocked`` for that security only.
Rules: docs/usstock_raw_hfq.md.
"""

import bisect
import csv
import hashlib
import json
import math
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, time
from zoneinfo import ZoneInfo

NEW_YORK = ZoneInfo("America/New_York")
MATCH_TOLERANCE = 1e-3      # LSEG / local close versus Yahoo event factor
JITTER_TOLERANCE = 1e-5     # Yahoo re-publishes the same factor with float noise
CLOSE_TOLERANCE = 0.05      # local last trade versus Yahoo close on the raw share basis
MAX_REFERENCE_GAP_DAYS = 4
YAHOO_SYMBOLS = {"BRKb.N": "BRK-B"}
CLASSES = {"Ordinary Shares": "stock", "American Depository Receipts": "stock",
           "Equity ETFs": "etf", "Alternative ETFs": "etf"}
YAHOO_TYPES = {"stock": "EQUITY", "etf": "ETF"}
# The RIC was reused: files before this day belong to another security (SPCX.O was a
# SPAC ETF until 2026-04, SpaceX from 2026-06-12). Its events cannot be applied to them.
REUSED_SINCE = {"SPCX.O": date(2026, 6, 12)}


class Blocked(Exception):
    """This security needs a person to look at it; its published files stay as they are."""


@dataclass
class Event:
    day: date
    kinds: list
    ids: list
    price: float
    volume: float
    dividend: float = 0.0
    sources: list = field(default_factory=list)


def number(value):
    text = (value or "").strip().replace(",", "")
    return float(text) if text else None


def lseg_date(value):
    return datetime.strptime(value.strip(), "%m/%d/%Y").date()


def sha256(path):
    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        while block := handle.read(1 << 20):
            digest.update(block)
    return digest.hexdigest()


class LsegActions:
    """Approved, completed dividends and capital changes of ``universe`` in COR-STND."""

    def __init__(self, path, universe):
        self.path, self.digest = str(path), sha256(path)
        self.classes, self.rows, self.through = {}, defaultdict(list), date.min
        with open(path, newline="", encoding="utf-8-sig") as handle:
            for raw in csv.DictReader(handle):
                if raw["Last Update Timestamp"]:
                    self.through = max(self.through, lseg_date(raw["Last Update Timestamp"][:10]))
                ric = raw["RIC"].strip()
                if ric not in universe:
                    continue
                label = raw["Refinitiv Classification Scheme Description"].strip()
                self.classes.setdefault(ric, set()).add(label)
                kind = raw["Corporate Actions Type"].strip()
                if kind in ("DIV", "CAP") and raw["Delete Marker"].strip() == "0" and raw["Record Status"].strip() == "COMP":
                    self.rows[ric].append((kind, raw))

    def instrument_class(self, ric):
        labels = self.classes.get(ric, set())
        if len(labels) != 1 or next(iter(labels)) not in CLASSES:
            raise Blocked(f"LSEG 证券类型不明确：{sorted(labels)}")
        return CLASSES[next(iter(labels))]

    def by_day(self, ric, start, end):
        """{ex-date: [(kind, id, price factor | None, volume factor, dividend, source)]}"""
        result, seen = defaultdict(list), set()
        for kind, raw in self.rows.get(ric, []):
            text = raw["Dividend Ex Date" if kind == "DIV" else "Capital Change Ex Date"]
            if not text.strip() or raw["Payment Status" if kind == "DIV" else "Event Status"].strip() != "APPD":
                continue
            day = lseg_date(text)
            if not start < day <= min(end, self.through):
                continue
            action = self._dividend(raw, day) if kind == "DIV" else self._capital(raw, day)
            if action and (day, *action[:5]) not in seen:
                seen.add((day, *action[:5]))
                result[day].append(action)
        return result

    def _source(self, **fields):
        return dict(provider="lseg_cor_stnd", source_file=self.path, source_sha256=self.digest, **fields)

    def _dividend(self, raw, day):
        amount = number(raw["Dividend Rate"])
        if amount is None or amount < 0:
            raise Blocked(f"LSEG {day} 分红金额无效")
        if amount == 0:
            return None
        currency = raw["Dividend Currency"].strip() or raw["Currency Code"].strip()
        if currency != "USD":
            raise Blocked(f"LSEG {day} 分红币种是 {currency}")
        event = raw["Issue Level Event ID"].strip().replace(",", "")
        return ("cash_dividend", event, None, 1.0, amount,
                self._source(kind="cash_dividend", event_id=event, dividend_rate=amount, currency=currency))

    def _capital(self, raw, day):
        label = raw["Capital Change Event Type Description"].strip()
        actual = number(raw["Actual Adjustment Factor"])
        if actual is None or actual <= 0:
            raise Blocked(f"LSEG {day} {label} 没有调整系数")
        factor = actual
        if label in ("Stock split", "Stock consolidation"):
            old, new = number(raw["Old Shares Terms"]), number(raw["New Shares Terms"])
            if not old or not new or not math.isclose(actual, old / new, rel_tol=2e-6, abs_tol=1e-6):
                raise Blocked(f"LSEG {day} {label} 比例与调整系数不一致")
            factor = old / new
        if math.isclose(factor, 1.0, rel_tol=0.0, abs_tol=1e-15):
            return None
        volume = 1.0 / factor if "Pricing and Volume" in raw["Actual Adjustment Type Description"] else 1.0
        event = raw["Issue Level Event ID"].strip().replace(",", "")
        payment = number(raw["Payment Amount"]) or 0.0
        return (label.lower().replace(" ", "_") or "capital_change", event, factor, volume, 0.0,
                self._source(kind="capital_change", event_id=event, event_description=label, payment_amount=payment,
                             payment_currency=raw["Payment Currency"].strip() or None,
                             applied_price_factor=factor, applied_volume_factor=volume))


def yahoo_symbol(ric):
    return YAHOO_SYMBOLS.get(ric) or ric.split(".", 1)[0]


class YahooChart:
    """One daily chart response: raw-basis closes, dividends and splits."""

    def __init__(self, ric, instrument_class, payload, source_file):
        chart = json.loads(payload)["chart"]
        results = chart.get("result") or []
        if chart.get("error") or len(results) != 1:
            raise Blocked(f"Yahoo 返回错误：{chart.get('error')}")
        result, meta = results[0], results[0].get("meta") or {}
        expected = (yahoo_symbol(ric).upper(), "USD", YAHOO_TYPES[instrument_class], "America/New_York")
        actual = (str(meta.get("symbol")).upper(), meta.get("currency"), meta.get("instrumentType"),
                  meta.get("exchangeTimezoneName"))
        if actual != expected:
            raise Blocked(f"Yahoo 证券对不上：应为 {expected}，实际 {actual}")
        self.source = dict(provider="yahoo_finance_chart", yahoo_symbol=expected[0], source_file=str(source_file),
                           source_sha256=hashlib.sha256(payload).hexdigest())
        local = lambda ts: datetime.fromtimestamp(int(ts), NEW_YORK).date()  # noqa: E731
        stamps = result.get("timestamp") or []
        closes = result["indicators"]["quote"][0].get("close") or []
        adjusted = result["indicators"]["adjclose"][0].get("adjclose") or []
        if not stamps or not len(stamps) == len(closes) == len(adjusted):
            raise Blocked("Yahoo 日线不完整")
        self.close = {local(ts): (c, a) for ts, c, a in zip(stamps, closes, adjusted) if c and a and c > 0 and a > 0}
        self.days = sorted(self.close)
        events = result.get("events") or {}
        self.splits = sorted((local(e["date"]), float(e["numerator"]), float(e["denominator"]), str(k))
                             for k, e in (events.get("splits") or {}).items())
        self.dividends = sorted((local(e["date"]), float(e["amount"]), str(k))
                                for k, e in (events.get("dividends") or {}).items())
        if any(n <= 0 or d <= 0 for _, n, d, _ in self.splits):
            raise Blocked("Yahoo 拆股比例无效")

    def later_splits(self, day):
        """Factor that turns a raw price of ``day`` into Yahoo's split-adjusted basis."""
        return math.prod(d / n for when, n, d, _ in self.splits if when > day)

    def raw_close(self, day):
        return self.close[day][0] / self.later_splits(day) if day in self.close else None

    def dividend_factor(self, day):
        i = bisect.bisect_left(self.days, day)
        if i == 0 or i >= len(self.days) or self.days[i] != day:
            raise Blocked(f"Yahoo {day} 除权日前后缺日线")
        ratio = lambda d: self.close[d][1] / self.close[d][0]  # noqa: E731
        return ratio(self.days[i - 1]) / ratio(day)


def plain_ratio(numerator, denominator):
    """A real split or consolidation (4:1, 3:2, 1:10); spin-offs come as 1281:1000 and the like."""
    if not (numerator.is_integer() and denominator.is_integer()):
        return False
    low, high = sorted((numerator, denominator))
    return low != high and (high <= 10 or (low == 1 and high <= 100))


def previous_close(closes, days, day):
    i = bisect.bisect_left(days, day) - 1
    if i < 0 or (day - days[i]).days > MAX_REFERENCE_GAP_DAYS:
        raise Blocked(f"{day} 除权日前没有可用的本地收盘价")
    return days[i], closes[days[i]]


def yahoo_events(chart, closes, start, end, lseg_through, reviewed):
    """Events of ``chart`` in ``(start, end]``, checked against the local close."""
    days, events = sorted(closes), {}
    for day, numerator, denominator, key in chart.splits:
        if not start < day <= end:
            continue
        price, volume = denominator / numerator, numerator / denominator
        if day in reviewed:
            price, volume = reviewed[day]
        elif day > lseg_through and not plain_ratio(numerator, denominator):
            raise Blocked(f"{day} Yahoo 记为 {numerator:g}:{denominator:g} 拆股，可能是业务剥离，需要人工确认成交量系数")
        if day in events:
            raise Blocked(f"{day} 有两次拆股")
        kind = "stock_split" if price < 1 else "stock_consolidation"
        events[day] = Event(day, [kind], [f"yahoo:split:{key}"], price, volume, sources=[dict(
            chart.source, kind="capital_change", event_id=f"yahoo:split:{key}",
            split_ratio=f"{numerator:g}:{denominator:g}", applied_price_factor=price, applied_volume_factor=volume)])
    for day, amount, key in chart.dividends:
        if not start < day <= end:
            continue
        if day in events:
            raise Blocked(f"{day} 分红和拆股在同一天，需要人工确认")
        paid = amount / chart.later_splits(day)
        factor = chart.dividend_factor(day)
        reference_day, reference = previous_close(closes, days, day)
        local = (reference - paid) / reference
        if abs(local / factor - 1) > MATCH_TOLERANCE:
            raise Blocked(f"{day} 分红 {paid:g} 与 Yahoo 复权价不一致（{local:.6f} / {factor:.6f}）")
        events[day] = Event(day, ["cash_dividend"], [f"yahoo:dividend:{key}"], factor, 1.0, paid, [dict(
            chart.source, kind="cash_dividend", event_id=f"yahoo:dividend:{key}", currency="USD",
            event_basis_dividend_amount=paid, reference_trading_day=str(reference_day), reference_close=reference,
            local_close_event_factor=local, applied_price_factor=factor)])
    return events


def lseg_event(actions, closes, day):
    """Combine one day of LSEG actions -> (kinds, price factor, volume factor)."""
    cash = [a for a in actions if a[0] == "cash_dividend"]
    capital = [a for a in actions if a[0] != "cash_dividend"]
    volume = math.prod(a[3] for a in capital)
    price = 1.0
    if cash:
        if volume != 1.0:
            raise Blocked(f"{day} LSEG 分红和拆股在同一天，需要人工确认")
        paid = math.fsum(a[4] for a in cash)
        _, reference = previous_close(closes, sorted(closes), day)
        price = (reference - paid) / reference
        returned = [a for a in capital if a[0] == "return_of_capital"]
        if returned:
            # The same payment, reported once as a dividend and once as a capital change.
            same = (math.isclose(math.fsum(a[5]["payment_amount"] for a in returned), paid, abs_tol=1e-12)
                    and {a[5]["payment_currency"] for a in returned if a[5]["payment_currency"]} == {"USD"}
                    and math.isclose(math.prod(a[2] for a in returned), price, rel_tol=1e-5, abs_tol=1e-6))
            if not same:
                raise Blocked(f"{day} LSEG 分红与资本返还不一致")
            capital = [a for a in capital if a[0] != "return_of_capital"]
    price *= math.prod(a[2] for a in capital)
    return sorted({a[0] for a in actions}), price, volume


def check_closes(chart, closes, days):
    """Every checked local close must be Yahoo's close on the raw basis: catches a missed or misdated split."""
    bad = []
    for day in days:
        reference = chart.raw_close(day)
        if reference is None:
            raise Blocked(f"Yahoo 缺 {day} 的日线")
        if abs(closes[day] / reference - 1) > CLOSE_TOLERANCE:
            bad.append(f"{day} 本地 {closes[day]:g} / Yahoo {reference:g}")
    if bad:
        raise Blocked(f"收盘价对不上 {len(bad)} 天：{'；'.join(bad[:3])}")


def resolve(ric, chart, lseg, closes, end, previous=None, reviewed=None):
    """-> (events oldest first, audit rows). ``closes`` holds only days with trades.

    ``previous`` is the published ``{day: price factor}``; float noise keeps the old
    value, so unchanged history is not rewritten. A published event that disappears blocks.
    """
    previous, reviewed = previous or {}, reviewed or {}
    start = max(min(closes), REUSED_SINCE.get(ric, date.min))
    closes = {day: value for day, value in closes.items() if day >= start}
    events = yahoo_events(chart, closes, start, end, lseg.through, reviewed)
    if events and ric in REUSED_SINCE:
        raise Blocked(f"代码换过证券，{min(events)} 的事件不能套到 {start} 以前，需要人工处理")
    audits = []
    by_day = lseg.by_day(ric, start, end)
    for day in sorted(set(events) | set(by_day)):
        event = events.get(day)
        kinds, price, volume = lseg_event(by_day[day], closes, day) if day in by_day else ([], None, None)
        difference = abs(price / event.price - 1) if event and kinds else None
        if event is None:
            raise Blocked(f"{day} LSEG 有 {'+'.join(kinds)}，Yahoo 没有")
        if difference is not None and difference > MATCH_TOLERANCE:
            raise Blocked(f"{day} LSEG 因子 {price:.6f} 与 Yahoo {event.price:.6f} 不一致")
        audits.append(dict(day=day, status="matched" if kinds else "yahoo_only", lseg_kinds="+".join(kinds),
                           yahoo_kinds="+".join(event.kinds), lseg_price=price, yahoo_price=event.price,
                           difference=difference, lseg_ids=[a[1] for a in by_day.get(day, [])],
                           yahoo_ids=list(event.ids)))
        if kinds:
            if day not in reviewed:
                event.volume = volume
            if not event.dividend:
                event.kinds = kinds
            event.sources += [a[5] for a in by_day[day]]
        old = previous.get(day)
        if old and abs(event.price / old - 1) <= JITTER_TOLERANCE:
            event.price = old
    if lost := sorted(set(previous) - set(events)):
        raise Blocked(f"已发布的事件在来源里消失：{lost[0]} 等 {len(lost)} 个")
    return [events[day] for day in sorted(events)], audits


def cumulative(events):
    """[(event, cumulative price, cumulative volume)]: product of this and all later events."""
    price = volume = 1.0
    chain = []
    for event in reversed(events):
        price, volume = price * event.price, volume * event.volume
        chain.append((event, price, volume))
    return chain[::-1]


def effective_utc(day):
    return datetime.combine(day, time(9, 30), tzinfo=NEW_YORK).astimezone(UTC)
