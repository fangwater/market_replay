import json
import tempfile
import unittest
from datetime import date, datetime
from pathlib import Path
from unittest import mock

from scripts import usstock_actions as actions
from scripts import usstock_raw_hfq as hfq

DAYS = [date(2026, 11, d) for d in (16, 17, 18, 19, 20)]


def chart(closes, adjusted=None, splits=(), dividends=(), ric="AAA.O", **meta):
    stamp = lambda d: int(datetime(d.year, d.month, d.day, 9, 30, tzinfo=actions.NEW_YORK).timestamp())  # noqa: E731
    result = dict(
        meta=dict(symbol="AAA", currency="USD", instrumentType="EQUITY", exchangeTimezoneName="America/New_York") | meta,
        timestamp=[stamp(d) for d in DAYS],
        indicators=dict(quote=[dict(close=closes)], adjclose=[dict(adjclose=adjusted or closes)]),
        events=dict(splits={str(stamp(d)): dict(date=stamp(d), numerator=n, denominator=m) for d, n, m in splits},
                    dividends={str(stamp(d)): dict(date=stamp(d), amount=a) for d, a in dividends}))
    return actions.YahooChart(ric, "stock", json.dumps(dict(chart=dict(result=[result], error=None))).encode(), "x.json")


class Lseg:
    def __init__(self, through=date(2026, 8, 14), rows=None):
        self.through, self.rows = through, rows or {}

    def by_day(self, ric, start, end):
        return {d: v for d, v in self.rows.items() if start < d <= min(end, self.through)}


def lseg_split(factor, volume):
    return [("stock_split", "1", factor, volume, 0.0, dict(source_file="l", source_sha256="0" * 64))]


class ActionTests(unittest.TestCase):
    def resolve(self, c, closes, lseg=None, **kw):
        return actions.resolve(kw.pop("ric", "AAA.O"), c, lseg or Lseg(), dict(zip(DAYS, closes)), DAYS[-1], **kw)

    def test_split_scales_history_price_down_and_volume_up(self):
        c = chart([10, 10, 10, 10, 10], splits=[(DAYS[4], 10, 1)])
        local = [100, 100, 100, 100, 10]
        actions.check_closes(c, dict(zip(DAYS, local)), DAYS)
        events, audits = self.resolve(c, local)
        self.assertEqual([(e.day, e.price, e.volume) for e in events], [(DAYS[4], 0.1, 10.0)])
        self.assertEqual(audits[0]["status"], "yahoo_only")

    def test_missed_split_is_caught_by_close_check(self):
        with self.assertRaises(actions.Blocked):
            actions.check_closes(chart([10] * 5), dict(zip(DAYS, [100, 100, 100, 100, 10])), DAYS)

    def test_dividend_before_a_split_is_put_on_its_own_share_basis(self):
        # 1.0 per share paid on DAYS[1] at a raw close of 100; Yahoo restates it to 0.1 after the 10:1 split.
        c = chart([10] * 5, [9.9, 10, 10, 10, 10], [(DAYS[4], 10, 1)], [(DAYS[1], 0.1)])
        events, _ = self.resolve(c, [100, 100, 100, 100, 10])
        self.assertAlmostEqual(events[0].dividend, 1.0)
        self.assertAlmostEqual(events[0].price, 0.99)
        chain = actions.cumulative(events)
        self.assertAlmostEqual(chain[0][1], 0.099)
        self.assertAlmostEqual(chain[0][2], 10.0)

    def test_spin_off_ratio_waits_for_a_person(self):
        c = chart([100] * 5, splits=[(DAYS[2], 1281, 1000)])
        with self.assertRaises(actions.Blocked):
            self.resolve(c, [128.1, 128.1, 100, 100, 100])
        events, _ = self.resolve(c, [128.1, 128.1, 100, 100, 100], reviewed={DAYS[2]: (1000 / 1281, 1.0)})
        self.assertEqual(events[0].volume, 1.0)

    def test_lseg_decides_volume_and_must_agree(self):
        c = chart([100] * 5, splits=[(DAYS[2], 1281, 1000)])
        local = [128.1, 128.1, 100, 100, 100]
        events, audits = self.resolve(c, local, Lseg(DAYS[-1], {DAYS[2]: lseg_split(1000 / 1281, 1.0)}))
        self.assertEqual((events[0].volume, audits[0]["status"]), (1.0, "matched"))
        for bad in ({DAYS[2]: lseg_split(0.5, 2.0)}, {DAYS[3]: lseg_split(0.5, 2.0), DAYS[2]: lseg_split(1000 / 1281, 1)}):
            with self.assertRaises(actions.Blocked):
                self.resolve(c, local, Lseg(DAYS[-1], bad))

    def test_float_noise_keeps_published_factor_and_lost_event_blocks(self):
        c = chart([100] * 5, [99, 100, 100, 100, 100], dividends=[(DAYS[1], 1.0)])
        events, _ = self.resolve(c, [100] * 5, previous={DAYS[1]: 0.990000001})
        self.assertEqual(events[0].price, 0.990000001)
        with self.assertRaises(actions.Blocked):
            self.resolve(chart([100] * 5), [100] * 5, previous={DAYS[1]: 0.99})

    def test_reused_ric_events_never_reach_the_earlier_security(self):
        with mock.patch.dict(actions.REUSED_SINCE, {"AAA.O": DAYS[1]}), self.assertRaises(actions.Blocked):
            self.resolve(chart([50] * 5, splits=[(DAYS[3], 2, 1)]), [22, 100, 100, 50, 50])

    def test_wrong_security_is_blocked(self):
        with self.assertRaises(actions.Blocked):
            chart([1] * 5, currency="CAD")


class PipelineTests(unittest.TestCase):
    def plan(self, folder, c, closes, entry):
        days = {}
        for day in DAYS:
            path = Path(folder, f"{day:%Y%m%d}.parquet")
            path.touch()
            days[day] = (str(path), 1, 1)
        lseg = Lseg()
        lseg.instrument_class = lambda ric: "stock"
        by_path = {days[d][0]: v for d, v in zip(DAYS, closes)}
        with mock.patch.object(hfq, "yahoo_chart", return_value=c), \
                mock.patch.object(hfq, "last_trade_close", side_effect=by_path.get):
            return hfq.plan_security({}, "AAA.O", days, entry, lambda: lseg, {})

    def test_only_changed_days_until_a_new_event_rewrites_history(self):
        with tempfile.TemporaryDirectory() as folder:
            flat = chart([100] * 5)
            first = self.plan(folder, flat, [100] * 5, {})
            self.assertTrue(first["rewrite"])
            self.assertEqual(first["process"], DAYS)
            entry = json.loads(json.dumps(dict(events=first["chain"], inputs=first["inputs"])))
            self.assertIsNone(self.plan(folder, flat, [100] * 5, entry))
            del entry["inputs"][str(DAYS[4])]
            daily = self.plan(folder, flat, [100] * 5, entry)
            self.assertEqual((daily["rewrite"], daily["process"]), (False, [DAYS[4]]))
            split = chart([50] * 5, splits=[(DAYS[4], 2, 1)])
            self.assertEqual(self.plan(folder, split, [100, 100, 100, 100, 50], entry)["process"], DAYS)

    def test_blocks_are_pushed_once_and_failures_after_a_day(self):
        state = {}
        self.assertEqual(len(hfq.problems_to_push(state, {"A": "x"}, {"B": "timeout 1"}, 0)), 1)
        self.assertEqual(hfq.problems_to_push(state, {"A": "x"}, {"B": "timeout 2"}, 3600), [])
        self.assertEqual(hfq.problems_to_push(state, {"A": "x"}, {"B": "timeout 3"}, 90000), ["B：timeout 3"])
        self.assertEqual(hfq.problems_to_push(state, {"A": "x"}, {"B": "timeout 4"}, 99999), [])
        self.assertEqual(hfq.problems_to_push(state, {"A": "y"}, {}, 99999), ["A：y"])


if __name__ == "__main__":
    unittest.main()
