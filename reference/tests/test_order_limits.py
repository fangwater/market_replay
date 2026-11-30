import unittest

from cn_futures_ref.models import DataError
from cn_futures_ref.order_limits import (
    contract_matches,
    normalize_contract_code,
    normalize_rule,
    resolve_effective,
)


class OrderLimitRuleTests(unittest.TestCase):
    def test_normalizes_czce_contract_codes_and_matches_3_or_4_digits(self):
        self.assertEqual(normalize_contract_code("CZCE", "AP701"), "AP2701")
        self.assertEqual(normalize_contract_code("CZCE", "AP2701"), "AP2701")
        self.assertEqual(normalize_contract_code("GFEX", "lc2701"), "LC2701")
        self.assertTrue(contract_matches("CZCE", "AP2701", "AP701"))
        self.assertTrue(contract_matches("CZCE", "AP701", "AP2701"))
        self.assertFalse(contract_matches("CZCE", "AP2701", "AP705"))

    def test_normalizes_and_validates_rule(self):
        rule = normalize_rule(
            {
                "rule_id": "czce-20261124-ap2701-min-open",
                "exchange": "郑商所",
                "product_id": "ap",
                "contracts": ["AP701"],
                "instrument_type": "FUTURE",
                "effective_from": "2026-11-24",
                "effective_to": None,
                "min_open_lots": 2,
                "min_close_lots": None,
                "max_order_lots": None,
                "max_daily_open_lots": None,
                "exemptions": [],
                "evidence": ["自2026年11月24日起，苹果期货2701合约每次最小开仓下单量调整为2手"],
            },
            source_url="https://www.czce.com.cn/notice/ap2701",
            source_sha256="abc123",
        )
        self.assertEqual(rule["exchange"], "CZCE")
        self.assertEqual(rule["product_id"], "AP")
        self.assertEqual(rule["contracts"], '["AP2701"]')
        self.assertEqual(rule["min_open_lots"], 2)
        self.assertIsNone(rule["min_close_lots"])
        self.assertEqual(rule["review_status"], "PENDING")

    def test_rejects_rule_without_any_limit_value(self):
        with self.assertRaises(DataError):
            normalize_rule(
                {
                    "rule_id": "empty-limit",
                    "exchange": "GFEX",
                    "product_id": "LC",
                    "contracts": ["LC2701"],
                    "effective_from": "2026-09-22",
                    "source_url": "http://www.gfex.com.cn/notice",
                }
            )

    def test_resolves_effective_limits_with_contract_override_and_date_precedence(self):
        rules = [
            {
                "id": 1,
                "rule_key": "gfex-20260209-pd2702",
                "exchange": "GFEX",
                "product_id": "PD",
                "contracts": ["PD2702"],
                "instrument_type": "FUTURE",
                "effective_from": "2026-02-09",
                "effective_to": None,
                "min_open_lots": 2,
                "min_close_lots": 1,
                "max_order_lots": None,
                "max_daily_open_lots": 300,
                "exemptions": ["套期保值交易", "做市交易"],
                "source_url": "http://www.gfex.com.cn/notice/10",
                "review_status": "VERIFIED",
                "start_ts": "2026-02-09T00:00:00+00:00",
            },
            {
                "id": 2,
                "rule_key": "gfex-20260320-pd2702",
                "exchange": "GFEX",
                "product_id": "PD",
                "contracts": ["PD2702"],
                "instrument_type": "FUTURE",
                "effective_from": "2026-03-20",
                "effective_to": None,
                "min_open_lots": 1,
                "min_close_lots": 1,
                "max_order_lots": None,
                "max_daily_open_lots": None,
                "exemptions": [],
                "source_url": "http://www.gfex.com.cn/notice/14",
                "review_status": "VERIFIED",
                "start_ts": "2026-03-20T00:00:00+00:00",
            },
            {
                "id": 3,
                "rule_key": "czce-20261124-ap2701",
                "exchange": "CZCE",
                "product_id": "AP",
                "contracts": ["AP2701"],
                "instrument_type": "FUTURE",
                "effective_from": "2026-11-24",
                "effective_to": None,
                "min_open_lots": 2,
                "min_close_lots": None,
                "max_order_lots": None,
                "max_daily_open_lots": None,
                "exemptions": [],
                "source_url": "https://www.czce.com.cn/notice/186",
                "review_status": "VERIFIED",
                "start_ts": "2026-11-24T00:00:00+00:00",
            },
        ]
        # Before Mar 20 adjustment, PD2702 min_open_lots was 2
        feb = resolve_effective(rules, as_of="2026-02-15", venue="GFEX", instrument="pd2702")
        self.assertEqual(feb["resolved"]["minOpenLots"], 2)
        self.assertEqual(feb["resolved"]["maxDailyOpenLots"], 300)

        # After Mar 20 adjustment, PD2702 min_open_lots drops to 1 while retaining 300 daily open limit
        nov = resolve_effective(rules, as_of="2026-11-30", venue="GFEX", instrument="pd2702")
        self.assertEqual(nov["resolved"]["minOpenLots"], 1)
        self.assertEqual(nov["resolved"]["maxDailyOpenLots"], 300)

        # CZCE AP701 (3-digit) matches AP2701 (4-digit) rule
        ap = resolve_effective(rules, as_of="2026-11-30", venue="CZCE", instrument="AP701")
        self.assertTrue(ap["resolved"]["hasExchangeOverride"])
        self.assertEqual(ap["resolved"]["canonicalInstrumentId"], "AP2701")
        self.assertEqual(ap["resolved"]["minOpenLots"], 2)
        self.assertEqual(ap["resolved"]["minCloseLots"], 1)

        # Unlisted contract defaults cleanly to 1 without override
        ap_far = resolve_effective(rules, as_of="2026-11-30", venue="CZCE", instrument="AP705")
        self.assertFalse(ap_far["resolved"]["hasExchangeOverride"])
        self.assertEqual(ap_far["resolved"]["minOpenLots"], 1)


if __name__ == "__main__":
    unittest.main()
