"""Order-limit rule validation, versioning, and effective metadata resolution."""

import hashlib
import json
import re
from datetime import datetime, timedelta, timezone

from . import storage
from .models import DataError, normalize_venue
from .source import parse_date


_CHINA_TZ = timezone(timedelta(hours=8))
SUPPORTED_EXCHANGES = {"CFFEX", "SHFE", "INE", "DCE", "CZCE", "GFEX"}
_CZCE_3DIGIT = re.compile(r"^([A-Z]+)(\d{3})$")
_CZCE_4DIGIT = re.compile(r"^([A-Z]+)(\d{4})$")


def _positive_int(value, label, allow_zero=False):
    if value is None or value == "":
        return None
    if isinstance(value, bool):
        raise DataError("%s must be an integer: %r" % (label, value))
    try:
        parsed = int(value)
    except (TypeError, ValueError):
        raise DataError("%s must be an integer: %r" % (label, value))
    if str(value).strip() != str(parsed) and not isinstance(value, int):
        raise DataError("%s must be an integer: %r" % (label, value))
    minimum = 0 if allow_zero else 1
    if parsed < minimum:
        raise DataError("%s must be >= %d: %r" % (label, minimum, value))
    return parsed


def normalize_contract_code(exchange, contract):
    """Normalize contract code to canonical uppercase; expand CZCE 3-digit codes."""
    raw = str(contract or "").strip().upper()
    if not raw:
        return ""
    if exchange == "CZCE":
        match = _CZCE_3DIGIT.match(raw)
        if match:
            product, yymm = match.groups()
            # Map 3-digit CZCE year code (e.g. 701 -> 2701, 605 -> 2605) in 2020s.
            return "%s2%s" % (product, yymm)
    return raw


def contract_matches(exchange, rule_contract, query_instrument):
    """Match a rule contract against a queried instrument (handling CZCE 3/4-digit)."""
    left = normalize_contract_code(exchange, rule_contract)
    right = normalize_contract_code(exchange, query_instrument)
    if left == right:
        return True
    if exchange == "CZCE":
        left_m = _CZCE_4DIGIT.match(left)
        right_m = _CZCE_4DIGIT.match(right)
        if left_m and right_m:
            return left_m.group(1) == right_m.group(1) and left_m.group(2)[-3:] == right_m.group(2)[-3:]
    return False


def infer_product_from_instrument(instrument):
    raw = str(instrument or "").strip().upper()
    match = re.match(r"^([A-Z]+)", raw)
    return match.group(1) if match else ""


def normalize_rule(rule, source_url=None, source_sha256=None, analysis_id=None,
                   default_review_status="PENDING"):
    if not isinstance(rule, dict):
        raise DataError("order-limit rule must be a JSON object")
    rule_key = str(rule.get("rule_id") or rule.get("rule_key") or "").strip()
    exchange = normalize_venue(rule.get("exchange"))
    product_id = str(rule.get("product_id") or rule.get("product") or "").strip().upper()
    if not rule_key or exchange not in SUPPORTED_EXCHANGES:
        raise DataError("rule_id and a supported exchange are required")
    if not product_id:
        raise DataError("order-limit rule %s requires product_id" % rule_key)
    raw_contracts = rule.get("contracts") or []
    if not isinstance(raw_contracts, list):
        raise DataError("order-limit rule %s contracts must be a list" % rule_key)
    contracts = sorted({
        normalize_contract_code(exchange, item)
        for item in raw_contracts
        if str(item or "").strip()
    })
    instrument_type = str(rule.get("instrument_type") or "FUTURE").upper()
    if instrument_type not in ("FUTURE", "OPTION", "BOTH"):
        raise DataError("order-limit rule %s has invalid instrument_type" % rule_key)
    effective_from = parse_date(rule.get("effective_from"), "effective_from")
    effective_to = rule.get("effective_to") or None
    if effective_to:
        effective_to = parse_date(effective_to, "effective_to")
        if effective_to < effective_from:
            raise DataError("effective_to must not precede effective_from")

    min_open_lots = _positive_int(rule.get("min_open_lots"), "min_open_lots")
    min_close_lots = _positive_int(rule.get("min_close_lots"), "min_close_lots")
    max_order_lots = _positive_int(rule.get("max_order_lots"), "max_order_lots")
    max_daily_open_lots = _positive_int(
        rule.get("max_daily_open_lots"), "max_daily_open_lots", allow_zero=True
    )
    if all(
        value is None
        for value in (min_open_lots, min_close_lots, max_order_lots, max_daily_open_lots)
    ):
        raise DataError(
            "order-limit rule %s must specify at least one numeric limit" % rule_key
        )
    if (
        min_open_lots is not None
        and max_order_lots is not None
        and max_order_lots < min_open_lots
    ):
        raise DataError("max_order_lots must be >= min_open_lots")

    exemptions = [
        str(value).strip() for value in (rule.get("exemptions") or [])
        if str(value or "").strip()
    ]
    evidence = [
        str(value).strip() for value in (rule.get("evidence") or [])
        if str(value or "").strip()
    ]
    resolved_url = str(source_url or rule.get("source_url") or "").strip()
    resolved_sha = str(source_sha256 or rule.get("source_sha256") or "").strip()
    if not resolved_url:
        raise DataError("source_url is required")
    if not resolved_sha:
        resolved_sha = hashlib.sha256(
            ("%s|%s|%s" % (resolved_url, rule_key, effective_from)).encode("utf-8")
        ).hexdigest()

    review_status = str(rule.get("review_status") or default_review_status).upper()
    if review_status not in ("PENDING", "VERIFIED", "REJECTED"):
        raise DataError("invalid review_status: %s" % review_status)

    executable = {
        "rule_key": rule_key,
        "exchange": exchange,
        "product_id": product_id,
        "contracts": contracts,
        "instrument_type": instrument_type,
        "effective_from": effective_from,
        "effective_to": effective_to,
        "min_open_lots": min_open_lots,
        "min_close_lots": min_close_lots,
        "max_order_lots": max_order_lots,
        "max_daily_open_lots": max_daily_open_lots,
        "exemptions": exemptions,
        "evidence": evidence,
        "source_url": resolved_url,
        "source_sha256": resolved_sha,
    }
    payload = json.dumps(executable, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    now = datetime.now(timezone.utc).replace(microsecond=0)
    return {
        **executable,
        "rule_hash": hashlib.sha256(payload.encode("utf-8")).hexdigest(),
        "analysis_id": analysis_id,
        "contracts": json.dumps(contracts, ensure_ascii=False),
        "exemptions": json.dumps(exemptions, ensure_ascii=False),
        "evidence": json.dumps(evidence, ensure_ascii=False),
        "review_status": review_status,
        "start_ts": now,
        "update_ts": now,
    }


def import_document(connection, document, default_review_status="PENDING"):
    if isinstance(document, dict) and "order_limit_rules" in document:
        rules = document["order_limit_rules"]
    elif isinstance(document, dict) and "rules" in document:
        rules = document["rules"]
    elif isinstance(document, list):
        rules = document
    else:
        rules = [document]
    if not rules:
        raise DataError("order-limit rule document is empty")
    result = {"processed": 0, "inserted": 0, "confirmed": 0, "ruleIds": []}
    try:
        for rule in rules:
            normalized = normalize_rule(rule, default_review_status=default_review_status)
            saved = storage.upsert_order_limit_rule(connection, normalized)
            result["processed"] += 1
            result["inserted" if saved["inserted"] else "confirmed"] += 1
            result["ruleIds"].append(saved["id"])
        connection.commit()
    except Exception:
        connection.rollback()
        raise
    return result


def import_json(connection, text, default_review_status="PENDING"):
    try:
        document = json.loads(text)
    except json.JSONDecodeError as error:
        raise DataError("order-limit rule file is not valid JSON: %s" % error)
    return import_document(connection, document, default_review_status)


def save_analysis_rules(connection, analysis_id, analysis, notice):
    result = {"inserted": 0, "confirmed": 0, "invalid": []}
    try:
        for candidate in analysis.get("order_limit_rules") or []:
            if isinstance(candidate, dict) and str(candidate.get("instrument_type") or "").upper() == "OPTION":
                continue
            try:
                rule = normalize_rule(
                    candidate,
                    source_url=notice["source_url"],
                    source_sha256=notice["content_sha256"],
                    analysis_id=analysis_id,
                    default_review_status="PENDING",
                )
                saved = storage.upsert_order_limit_rule(connection, rule)
                result["inserted" if saved["inserted"] else "confirmed"] += 1
            except (DataError, TypeError, ValueError) as error:
                result["invalid"].append({
                    "ruleId": candidate.get("rule_id") if isinstance(candidate, dict) else None,
                    "error": str(error),
                })
        connection.commit()
    except Exception:
        connection.rollback()
        raise
    return result


def _is_active_on(rule, as_of):
    start = str(rule.get("effective_from") or "")
    end = rule.get("effective_to")
    if not start or start > as_of:
        return False
    if end and str(end) < as_of:
        return False
    return True


def resolve_effective(rules, as_of=None, venue=None, product=None, instrument=None):
    """Resolve active order-limit rules as of a trading date (YYYY-MM-DD)."""
    effective_date = parse_date(
        as_of or datetime.now(_CHINA_TZ).date().isoformat(), "asOf"
    )
    venue_filter = normalize_venue(venue) if venue else None
    product_filter = str(product or "").strip().upper() or None
    instrument_filter = str(instrument or "").strip() or None
    if instrument_filter and not product_filter:
        product_filter = infer_product_from_instrument(instrument_filter) or None

    active = []
    for rule in rules:
        if rule.get("instrument_type") == "OPTION":
            continue
        if not _is_active_on(rule, effective_date):
            continue
        if venue_filter and rule["exchange"].upper() != venue_filter:
            continue
        if product_filter and rule["product_id"].upper() != product_filter:
            continue
        contracts = list(rule.get("contracts") or [])
        if instrument_filter and contracts:
            if not any(
                contract_matches(rule["exchange"], item, instrument_filter)
                for item in contracts
            ):
                continue
        active.append(rule)

    if instrument_filter:
        # Merge product-wide rules first, then contract-specific rules, ordered oldest->newest.
        ordered = sorted(
            active,
            key=lambda item: (
                1 if item.get("contracts") else 0,
                str(item.get("effective_from") or ""),
                str(item.get("start_ts") or ""),
                int(item.get("id") or 0),
            ),
        )
        merged = {
            "venue": venue_filter or (ordered[-1]["exchange"] if ordered else None),
            "productId": product_filter,
            "instrumentId": instrument_filter,
            "canonicalInstrumentId": (
                normalize_contract_code(
                    venue_filter or ordered[-1]["exchange"], instrument_filter
                )
                if (venue_filter or ordered) else instrument_filter.upper()
            ),
            "asOf": effective_date,
            "minOpenLots": 1,
            "minCloseLots": 1,
            "maxOrderLots": None,
            "maxDailyOpenLots": None,
            "hasExchangeOverride": bool(ordered),
            "matchedRules": [],
        }
        field_pairs = (
            ("min_open_lots", "minOpenLots"),
            ("min_close_lots", "minCloseLots"),
            ("max_order_lots", "maxOrderLots"),
            ("max_daily_open_lots", "maxDailyOpenLots"),
        )
        for item in ordered:
            for src_key, dst_key in field_pairs:
                if item.get(src_key) is not None:
                    merged[dst_key] = item[src_key]
            merged["matchedRules"].append({
                "id": item.get("id"),
                "ruleKey": item.get("rule_key"),
                "scope": "CONTRACT" if item.get("contracts") else "PRODUCT",
                "contracts": item.get("contracts") or [],
                "effectiveFrom": item.get("effective_from"),
                "effectiveTo": item.get("effective_to"),
                "minOpenLots": item.get("min_open_lots"),
                "minCloseLots": item.get("min_close_lots"),
                "maxOrderLots": item.get("max_order_lots"),
                "maxDailyOpenLots": item.get("max_daily_open_lots"),
                "exemptions": item.get("exemptions") or [],
                "sourceUrl": item.get("source_url"),
                "reviewStatus": item.get("review_status"),
            })
        return {
            "asOf": effective_date,
            "resolved": merged,
            "rules": ordered,
        }

    # Without specific instrument, return all active rules sorted newest first,
    # plus a flattened summary per (exchange, product_id, contract).
    ordered = sorted(
        active,
        key=lambda item: (
            str(item.get("effective_from") or ""),
            str(item.get("start_ts") or ""),
            int(item.get("id") or 0),
        ),
    )
    by_scope = {}
    field_pairs = (
        ("min_open_lots", "minOpenLots"),
        ("min_close_lots", "minCloseLots"),
        ("max_order_lots", "maxOrderLots"),
        ("max_daily_open_lots", "maxDailyOpenLots"),
    )
    for item in ordered:
        targets = item.get("contracts") or ["*"]
        for contract in targets:
            key = (item["exchange"], item["product_id"], contract)
            entry = by_scope.setdefault(key, {
                "venue": item["exchange"],
                "productId": item["product_id"],
                "contract": None if contract == "*" else contract,
                "scope": "PRODUCT" if contract == "*" else "CONTRACT",
                "minOpenLots": None,
                "minCloseLots": None,
                "maxOrderLots": None,
                "maxDailyOpenLots": None,
                "effectiveFrom": item["effective_from"],
                "effectiveTo": item.get("effective_to"),
                "sourceUrl": item.get("source_url"),
                "ruleKeys": [],
            })
            for src_key, dst_key in field_pairs:
                if item.get(src_key) is not None:
                    entry[dst_key] = item[src_key]
            entry["effectiveFrom"] = item["effective_from"]
            entry["effectiveTo"] = item.get("effective_to")
            entry["sourceUrl"] = item.get("source_url")
            if item["rule_key"] not in entry["ruleKeys"]:
                entry["ruleKeys"].append(item["rule_key"])
    entries = sorted(
        by_scope.values(),
        key=lambda row: (row["venue"], row["productId"], row["contract"] or ""),
    )
    return {
        "asOf": effective_date,
        "count": len(entries),
        "limits": entries,
        "rules": list(reversed(ordered)),
    }
