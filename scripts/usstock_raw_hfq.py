#!/usr/bin/env python3
"""Keep the RAW US-stock HFQ bars (1min, 1h, 1day) in step with the RAW baselines.

The latest prices stay raw and history is scaled, so a new dividend or split rewrites
that security's whole history; otherwise only new or changed RAW days are processed.
Factors come from ``usstock_actions``. A security whose actions cannot be explained is
held back (its published files stay as they are) and reported; the others go on.
Everything is written to staging, checked and then renamed file by file.

    usstock_raw_hfq.py run [--ric RIC ...] [--keep-staging]
"""

import argparse
import csv
import json
import logging
import os
import shutil
import subprocess
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from urllib.parse import quote, urlencode
from urllib.request import ProxyHandler, Request, build_opener

if __package__:
    from . import mr_config, usstock_actions as actions, usstock_raw_daily as raw
else:
    import mr_config
    import usstock_actions as actions
    import usstock_raw_daily as raw

MINUTES, HFQ_MINUTES = "baseline_data_1m_raw", "baseline_data_1min_hfq_raw"
COARSE = ("1h", "1day")
YAHOO_URL = "https://query2.finance.yahoo.com/v8/finance/chart/"
YAHOO_START = date(2021, 6, 21)
YAHOO_MAX_AGE_S = 6 * 3600
OVERDUE_S = 24 * 3600


def label_day(label):
    return date(int(label[:4]), int(label[4:6]), int(label[6:8]))


def inventory(root, rics=None):
    """{ric: (venue, {day: (path, size, mtime_ns)})} of the published RAW minutes."""
    found = {}
    for venue in sorted(p for p in Path(root).iterdir() if p.is_dir() and not p.name.startswith("_")):
        for folder in sorted(venue.iterdir()):
            if rics and folder.name not in rics:
                continue
            days = {}
            with os.scandir(folder) as entries:
                for entry in entries:
                    if entry.name.endswith(".parquet") and entry.name[:8].isdigit():
                        stat = entry.stat()
                        days[label_day(entry.name)] = (entry.path, stat.st_size, stat.st_mtime_ns)
            if days:
                if folder.name in found:
                    raise ValueError(f"{folder.name} is published under two venues")
                found[folder.name] = (venue.name, days)
    return found


def last_trade_close(path):
    """Close of the last minute, or None for a day without a single trade."""
    import pyarrow.parquet as pq

    table = pq.ParquetFile(path).read(columns=["close", "volume"])
    if not sum(v or 0 for v in table["volume"].to_pylist()) > 0:
        return None
    return next((c for c in reversed(table["close"].to_pylist()) if c is not None and c > 0), None)


def yahoo_chart(config, ric, instrument_class, end):
    """The cached chart if it is recent and covers ``end``, else a fresh download."""
    path = Path(config["yahoo_root"]) / f"{ric}.json"
    if path.exists() and time.time() - path.stat().st_mtime < YAHOO_MAX_AGE_S:
        chart = actions.YahooChart(ric, instrument_class, path.read_bytes(), path)
        if chart.days[-1] >= end:
            return chart
    epoch = lambda d: int(datetime(d.year, d.month, d.day, tzinfo=UTC).timestamp())  # noqa: E731
    query = urlencode(dict(period1=epoch(YAHOO_START), period2=epoch(end + timedelta(days=2)), interval="1d",
                           events="div,splits", includeAdjustedClose="true"))
    proxy = config.get("yahoo_proxy")
    client = build_opener(ProxyHandler({"https": proxy, "http": proxy} if proxy else {}))
    request = Request(YAHOO_URL + quote(actions.yahoo_symbol(ric)) + "?" + query, headers={"User-Agent": "Mozilla/5.0"})
    for attempt in range(4):
        try:
            with client.open(request, timeout=45) as response:
                payload = response.read()
            break
        except OSError:
            if attempt == 3:
                raise
            time.sleep(2 * 2**attempt)
    chart = actions.YahooChart(ric, instrument_class, payload, path)
    if chart.days[-1] < end:
        raise RuntimeError(f"Yahoo 日线只到 {chart.days[-1]}，还没有 {end}")
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    tmp.write_bytes(payload)
    os.replace(tmp, path)
    return chart


def read_reviewed(path):
    """{ric: {day: (price factor, volume factor)}} confirmed by a person."""
    result = {}
    if Path(path).exists():
        with open(path, newline="") as handle:
            for row in csv.DictReader(handle):
                result.setdefault(row["ric"], {})[date.fromisoformat(row["day"])] = (
                    float(row["price_factor"]), float(row["volume_factor"]))
    return result


def plan_security(config, ric, days, entry, lseg, reviewed):
    """-> plan of one security, or None when nothing changed since the last publication."""
    known = entry.get("inputs", {})
    changed = [d for d, (_, size, mtime) in days.items() if known.get(str(d), [])[:2] != [size, mtime]]
    if not changed:
        return None
    closes = {d: known[str(d)][2] for d in days if d not in changed} if known else {}
    for day in changed:
        closes[day] = last_trade_close(days[day][0])
    live = {d: c for d, c in closes.items() if c}
    if not live:
        raise actions.Blocked("没有任何成交")
    instrument_class = lseg().instrument_class(ric)
    chart = yahoo_chart(config, ric, instrument_class, max(live))
    start = max(min(live), actions.REUSED_SINCE.get(ric, date.min))
    actions.check_closes(chart, live, sorted(d for d in changed if d in live and d >= start))
    previous = {date.fromisoformat(d): p for d, p, _ in entry.get("events", [])}
    events, audits = actions.resolve(ric, chart, lseg(), live, max(days), previous, reviewed.get(ric))
    chain = [[str(e.day), e.price, e.volume] for e in events]
    rewrite = chain != entry.get("events", [] if known else None)
    return dict(ric=ric, instrument_class=instrument_class, events=events, audits=audits, chain=chain,
                window=(min(days), max(days)), closes=live, rewrite=rewrite,
                process=sorted(days) if rewrite else sorted(changed),
                inputs={str(d): [size, mtime, closes[d]] for d, (_, size, mtime) in days.items()})


def build(config, plans, found, staging):
    """Write the HFQ minutes and coarse bars of ``plans`` under ``staging/out`` and check completeness."""
    bin_dir, out = Path(config["bin_dir"]), staging / "out"
    env = {**os.environ, "POLARS_MAX_THREADS": "1"}
    workers = str(config.get("hfq_workers", 8))
    with (staging / "actions.csv").open("w", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow(["ric", "effective_ts_utc", "cumulative_price_factor", "cumulative_volume_factor",
                         "window_start", "window_end"])
        writer.writerow(["_none", "2000-01-03T14:30:00+00:00", 1, 1, "2000-01-01", "2000-01-04"])
        for plan in plans:
            for event, price, volume in actions.cumulative(plan["events"]):
                writer.writerow([plan["ric"], actions.effective_utc(event.day).isoformat(), price, volume, *plan["window"]])
    files = []
    for plan in plans:
        venue, days = found[plan["ric"]]
        folder = staging / "in" / MINUTES / venue / plan["ric"]
        folder.mkdir(parents=True)
        for day in plan["process"]:
            os.symlink(days[day][0], folder / f"{day:%Y%m%d}.parquet")
            files.append((venue, plan["ric"], day))
    subprocess.run([bin_dir / "usstock_baseline_hfq_1min", "--raw", "--input-root", staging / "in" / MINUTES,
                    "--actions-csv", staging / "actions.csv", "--output-root", out / HFQ_MINUTES,
                    "--start", str(min(f[2] for f in files)), "--end", str(max(f[2] for f in files)),
                    "--workers", workers], check=True, env=env)
    sessions = raw.calendar_sessions(config["calendar"], min(f[2] for f in files), max(f[2] for f in files))
    jobs = []
    for venue, ric, day in files:
        path = out / HFQ_MINUTES / venue / ric / f"{day:%Y%m%d}.parquet"
        stat = path.stat()
        jobs.append(dict(input=str(path), venue=venue, ric=ric, day=f"{day:%Y%m%d}", hfq=True,
                         open_ts=sessions[day][0], close_ts=sessions[day][1],
                         source_bytes=stat.st_size, source_mtime_ns=stat.st_mtime_ns))
    (staging / "jobs.json").write_text(json.dumps(jobs))
    subprocess.run([bin_dir / "usstock_aggregate_baseline", "--jobs", staging / "jobs.json", "--out-root", out,
                    "--workers", workers, "--frequencies", ",".join(COARSE), "--execute"], check=True, env=env)
    for venue, ric, day in files:
        for frequency in COARSE:
            family = out / f"baseline_data_{frequency}_hfq_raw"
            for path in (family / venue / ric / f"{day:%Y%m%d}.parquet",
                         family / "_bars" / venue / ric / f"{day:%Y%m%d}.json.zst"):
                if not path.is_file():
                    raise RuntimeError(f"aggregator did not write {path}; staging kept")
    # The RAW inputs must still be the ones the factors were planned from.
    for venue, ric, day in files:
        path, size, mtime = found[ric][1][day]
        stat = os.stat(path)
        if (stat.st_size, stat.st_mtime_ns) != (size, mtime):
            raise RuntimeError(f"RAW input changed during the build: {path}")
    return len(files)


def write_postgres(config, plans, staging):
    """Replace the rows of ``plans`` in the two RAW factor tables, in one transaction."""
    points, audits = staging / "points.csv", staging / "audits.csv"
    dump = lambda value: json.dumps(value, sort_keys=True, separators=(",", ":"))  # noqa: E731
    with points.open("w", newline="") as handle:
        writer = csv.writer(handle)
        for plan in plans:
            for event, price, volume in actions.cumulative(plan["events"]):
                reference = (actions.previous_close(plan["closes"], sorted(plan["closes"]), event.day)
                             if event.dividend else (r"\N", r"\N"))
                digests = sorted({s["source_sha256"] for s in event.sources})
                writer.writerow([
                    plan["ric"], plan["instrument_class"], event.day, actions.effective_utc(event.day).isoformat(),
                    "+".join(event.kinds), ",".join(event.ids), *reference, event.dividend, event.price, event.volume,
                    price, volume, dump(event.sources), *plan["window"],
                    ";".join(sorted({s["source_file"] for s in event.sources})),
                    digests[0] if len(digests) == 1 else actions.hashlib.sha256("\n".join(digests).encode()).hexdigest()])
    with audits.open("w", newline="") as handle:
        writer = csv.writer(handle)
        for plan in plans:
            for a in plan["audits"]:
                writer.writerow([plan["ric"], plan["instrument_class"], a["day"], a["status"], a["lseg_kinds"],
                                 a["yahoo_kinds"], *(r"\N" if a[k] is None else a[k]
                                                     for k in ("lseg_price", "yahoo_price", "difference")),
                                 dump(dict(lseg_event_ids=a["lseg_ids"], yahoo_event_ids=a["yahoo_ids"]))])
    rics = ",".join(f"'{plan['ric']}'" for plan in plans)
    table = "public.adjustment_factor_us_equities_raw"
    audit = "public.adjustment_factor_us_equities_source_audit_raw"
    sql = f"""BEGIN;
DELETE FROM {table} WHERE ric IN ({rics});
DELETE FROM {audit} WHERE ric IN ({rics});
\\copy {table} (ric, instrument_class, effective_trading_day, effective_ts_utc, event_types, source_event_ids, reference_trading_day, reference_close, cash_dividend_amount, event_price_factor, event_volume_factor, cumulative_price_factor, cumulative_volume_factor, source_events, window_start, window_end, source_file, source_sha256) FROM '{points}' WITH (FORMAT csv, NULL '\\N')
\\copy {audit} (ric, instrument_class, effective_trading_day, status, lseg_event_types, yahoo_event_types, lseg_event_price_factor, yahoo_event_price_factor, relative_difference, details) FROM '{audits}' WITH (FORMAT csv, NULL '\\N')
COMMIT;
"""
    subprocess.run([config["psql"], "-X", "-q", "-v", "ON_ERROR_STOP=1", "-h", config["pg_socket"], "-p", "5433",
                    "-U", "u171", "-d", "market_metadata"], input=sql, text=True, check=True)


def notify(config, text):
    env = dict(os.environ)
    if Path(config["env_file"]).exists():
        for line in Path(config["env_file"]).read_text().splitlines():
            key, sep, value = line.strip().removeprefix("export ").partition("=")
            if sep and not key.startswith("#"):
                env.setdefault(key.strip(), value.strip().strip("'\""))
    subprocess.run([config["dingtalk"]], input=f"【美股 RAW HFQ】{text}\n", text=True, check=False, env=env)


def problems_to_push(state, blocked, failed, now):
    """New or changed blocks at once; download failures only after a day. Each is pushed once."""
    old, fresh, record = state.get("problems", {}), [], {}
    for ric, text in {**failed, **blocked}.items():
        entry = old.get(ric, {})
        same = entry.get("kind") == ("blocked" if ric in blocked else "failed") and (ric in failed or entry["text"] == text)
        entry = dict(kind="blocked" if ric in blocked else "failed", text=text,
                     since=entry["since"] if same else now, pushed=same and entry.get("pushed", False))
        if not entry["pushed"] and (ric in blocked or now - entry["since"] >= OVERDUE_S):
            entry["pushed"] = True
            fresh.append(f"{ric}：{text}")
        record[ric] = entry
    state["problems"] = record
    return fresh


def cycle(config, rics=None, keep_staging=False, report=lambda **_: None):
    """Bring every security's HFQ files up to its published RAW minutes (writer lock held)."""
    output_parent = Path(config["output_parent"])
    state_path = Path(config["runtime_root"]) / "hfq_state.json"
    state = json.loads(state_path.read_text()) if state_path.exists() else {"rics": {}}
    found = inventory(output_parent / MINUTES, rics)
    cache = []

    def lseg():
        if not cache:
            cache.append(actions.LsegActions(config["lseg_actions"], set(found)))
        return cache[0]

    pending = [ric for ric, (_, days) in found.items()
               if any(state["rics"].get(ric, {}).get("inputs", {}).get(str(d), [])[:2] != [size, mtime]
                      for d, (_, size, mtime) in days.items())]
    plans, blocked, failed = [], {}, {}
    if pending:
        report(hfq=dict(state="planning", rics=len(pending)))
        lseg()
        reviewed = read_reviewed(config["reviewed_actions"])

        def task(ric):
            try:
                return ric, plan_security(config, ric, found[ric][1], state["rics"].get(ric, {}), lseg, reviewed), None
            except Exception as error:  # one security must not hold back the others
                return ric, None, error

        with ThreadPoolExecutor(max_workers=4) as pool:
            for ric, plan, error in pool.map(task, pending):
                if error is None:
                    plans += [plan] if plan else []
                elif isinstance(error, actions.Blocked):
                    blocked[ric] = str(error)
                else:
                    failed[ric] = f"{type(error).__name__}: {error}"
        for ric, text in {**blocked, **failed}.items():
            logging.error("HFQ %s: %s", ric, text)
    files = 0
    if plans:
        staging = output_parent / "_staging" / f"raw_hfq_{time.strftime('%Y%m%dT%H%M%SZ', time.gmtime())}"
        staging.mkdir(parents=True)
        report(hfq=dict(state="building", rics=len(plans), rewritten=[p["ric"] for p in plans if p["rewrite"]]))
        files = build(config, plans, found, staging)
        if keep_staging:
            return dict(staging=str(staging), files=files, blocked=blocked, failed=failed)
        report(hfq=dict(state="publishing", files=files))
        for family in (HFQ_MINUTES, *(f"baseline_data_{f}_hfq_raw" for f in COARSE)):
            raw.publish_tree(staging / "out" / family, output_parent / family)
        write_postgres(config, plans, staging)
        for plan in plans:
            state["rics"][plan["ric"]] = dict(events=plan["chain"], inputs=plan["inputs"])
        shutil.rmtree(staging)
    fresh = [] if rics else problems_to_push(state, blocked, failed, time.time())
    if plans or fresh or not rics:
        raw.save_state(state_path, state)
    if fresh:
        notify(config, f"{len(fresh)} 只没有更新，其余照常：\n" + "\n".join(fresh))
    last = [max(entry["inputs"]) for entry in state["rics"].values()]
    result = dict(state="idle", published_files=files, rics=len(last), latest_day=max(last, default=None),
                  blocked=blocked, failed=failed)
    report(hfq=result)
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--config", type=Path)
    commands = parser.add_subparsers(dest="command", required=True)
    run = commands.add_parser("run")
    run.add_argument("--ric", action="append")
    run.add_argument("--keep-staging", action="store_true", help="build and check only; publish nothing")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    config = mr_config.usstock_raw(mr_config.load(args.config))
    try:
        with raw.writer_lock(config):
            result = cycle(config, args.ric, args.keep_staging, lambda **kw: logging.info("%s", kw))
    except BlockingIOError:
        parser.error("another RAW writer (service cycle or manual command) is running")
    print(json.dumps(result, ensure_ascii=False, indent=1))
    return 1 if result["blocked"] or result["failed"] else 0


if __name__ == "__main__":
    raise SystemExit(main())
