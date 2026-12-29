import unittest
from datetime import date, timedelta

from scripts.lseg import cme_baseline_daily as job


def utc_days(a, b):
    return {str(a + timedelta(i)) for i in range((b - a).days + 1)}


class CmeBaselineDailyTests(unittest.TestCase):
    def test_stops_at_the_first_day_with_a_missing_source(self):
        l1 = utc_days(date(2026, 12, 10), date(2026, 12, 18)) - {"2026-12-15"}
        l2 = {("NQ", d) for d in utc_days(date(2026, 12, 10), date(2026, 12, 18))}
        days, stop, missing = job.ready_days("NQ", date(2026, 12, 11), date(2026, 12, 19), l1, l2, set())
        self.assertEqual((days, stop), ([date(2026, 12, 14)], date(2026, 12, 15)))
        self.assertEqual(missing, [("2026-12-15", "l1")])
        days, stop, _ = job.ready_days("NQ", date(2026, 12, 11), date(2026, 12, 19), l1, l2, {("NQ", "2026-12-15", "l1")})
        self.assertEqual((days[-1], stop), (date(2026, 12, 18), None))
        self.assertNotIn(date(2026, 12, 15), days)  # no stub file for the lost session
        self.assertIn(date(2026, 12, 16), days)

    def test_monday_needs_sunday_and_closures_do_not_block(self):
        l1 = utc_days(date(2026, 12, 23), date(2026, 12, 24)) | {"2026-12-27", "2026-12-28"}
        l2 = {("ES", d) for d in l1}
        days, stop, _ = job.ready_days("ES", date(2026, 12, 23), date(2026, 12, 29), l1, l2, set())
        self.assertEqual((days, stop), ([date(2026, 12, 24), date(2026, 12, 28)], None))
        _, stop, missing = job.ready_days("ES", date(2026, 12, 24), date(2026, 12, 29), l1 - {"2026-12-27"}, l2, set())
        self.assertEqual((stop, missing), (date(2026, 12, 28), [("2026-12-27", "l1")]))

    def test_crypto_monday_needs_the_weekend_and_holidays_have_no_day(self):
        self.assertEqual(job.source_days("BTC", date(2026, 12, 21)), [date(2026, 12, d) for d in (18, 19, 20, 21)])
        self.assertEqual(job.source_days("HTE", date(2026, 9, 8))[0], date(2026, 9, 4))
        self.assertEqual(job.source_days("ES", date(2026, 12, 21)), [date(2026, 12, 20), date(2026, 12, 21)])
        l1 = utc_days(date(2026, 11, 24), date(2026, 11, 30))
        l2 = {("BTC", d) for d in l1}
        run = lambda have: job.ready_days("BTC", date(2026, 11, 25), date(2026, 12, 1), have, l2, set())
        self.assertEqual(run(l1), ([date(2026, 11, 27), date(2026, 11, 30)], None, []))
        self.assertEqual(run(l1 - {"2026-11-28"}), ([date(2026, 11, 27)], date(2026, 11, 30), [("2026-11-28", "l1")]))

    def test_spans_never_cross_a_month(self):
        days = [date(2026, 11, 27), date(2026, 11, 30), date(2026, 12, 1), date(2026, 12, 2)]
        self.assertEqual(job.month_spans(days), [(days[0], days[1]), (days[2], days[3])])
        self.assertEqual(job.previous_month(date(2026, 1, 1)), date(2025, 12, 1))

    def test_stub_and_bookless_days_are_held(self):
        usual = [(1380, 0)] * 5
        self.assertIsNone(job.bad_day(date(2026, 11, 27), (1156, 0), usual))
        self.assertIsNone(job.bad_day(date(2026, 11, 27), (216, 0), [(1055, 0)] * 5))  # grains after Thanksgiving
        self.assertIn("60 分钟", job.bad_day(date(2026, 11, 24), (60, 0), [(1055, 0)] * 5))
        self.assertIn("60 分钟", job.bad_day(date(2026, 11, 24), (60, 0), usual))
        self.assertIn("没有盘口", job.bad_day(date(2026, 12, 8), (1380, 1380), usual))

    def test_good_friday(self):
        self.assertTrue(job.closed(date(2026, 4, 3)) and job.closed(date(2027, 3, 26)) and not job.closed(date(2026, 11, 26)))

    def test_us_holidays(self):
        for d in ("2026-01-19", "2026-02-16", "2026-04-03", "2026-05-25", "2026-06-19", "2026-07-03", "2026-09-07",
                  "2026-11-26", "2026-12-25", "2027-07-05"):
            self.assertTrue(job.us_holiday(date.fromisoformat(d)), d)
        for d in ("2026-05-18", "2026-10-12", "2026-11-11", "2026-11-19", "2026-11-27", "2026-12-03", "2026-12-24"):
            self.assertFalse(job.us_holiday(date.fromisoformat(d)), d)


if __name__ == "__main__":
    unittest.main()
