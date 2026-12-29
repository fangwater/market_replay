#!/usr/bin/env python3
"""Daily update of the CME baselines (server job `cme-baseline-daily`, docs/lseg/cme_baseline_daily.md).

Per product, every trading day whose L1 and L2 source days are all delivered is built, in order:
  roll indicators -> roll (cme_roll.roll_daily) -> monthly size thresholds -> contract 1min -> 5min/15min/1h/1day
  -> HFQ offsets -> HFQ 1min -> HFQ 5min/15min/1h/1day
Files are built below `_staging/`, checked, and renamed into the archive. A product stops at its first
incomplete day and continues once the missing file arrives. Only problems are pushed (DingTalk).

  cme_baseline_daily.py run [--dry-run] [--products ES,TY]
"""
import argparse
import csv
import datetime as dt
import fcntl
import json
import os
import shutil
import statistics
import subprocess
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import mr_config  # noqa: E402

FREQS = ("5min", "15min", "1h", "1day")
# No tradable dominant contract any more (roll_daily ends blocked / expired); not maintained.
UNMAINTAINED = {"IBV", "JKM", "PHC", "TPY", "ZP"}
L2_LEDGER_FROM = "2026-11-23"  # earlier L2 days were delivered before l2-daily kept done.tsv
OVERDUE_DAYS = 7
CRYPTO = {"BTC", "HTE"}  # 24/7: weekend and holiday trades belong to the next business day (cme_roll indicators.rs)
WORKERS = "2"  # limits::AGGREGATION_WORKERS
DAY = dt.timedelta(1)
DATABASE_URL = ("postgresql:///market_metadata?host=%2Fmnt%2Fnvme-raid0-28t%2Ffanghaizhou%2Fpostgresql"
                "%2Fdomestic_futures%2F16%2Frun&port=5433&user=u171")


def date(s):
    return dt.date.fromisoformat(str(s)) if "-" in str(s) else dt.datetime.strptime(str(s), "%Y%m%d").date()


def closed(day):
    """Full Globex closures on a weekday: nothing to wait for."""
    return (day.month, day.day) in ((1, 1), (12, 25)) or day == easter(day.year) - 2 * DAY


def us_holiday(day):
    """Weekday US holidays with a short session or none, depending on the product."""
    if closed(day):
        return True
    d, nth = day, (day.day - 1) // 7 + 1
    if d.weekday() == 0 and ((d.month, nth) in ((1, 3), (2, 3), (9, 1)) or d.month == 5 and d.day > 24):
        return True  # MLK, Presidents, Labor, Memorial Day
    if d.weekday() == 3 and (d.month, nth) == (11, 4):
        return True
    # Juneteenth, Independence Day, Christmas, New Year: Sunday -> Monday; July 4 and Christmas also Saturday -> Friday
    fixed = [(6, 19), (7, 4), (12, 25), (1, 1)]
    before, after = d - DAY, d + DAY
    return ((d.month, d.day) in fixed or d.weekday() == 0 and (before.month, before.day) in fixed
            or d.weekday() == 4 and (after.month, after.day) in ((7, 4), (12, 25)))


def easter(y):
    a, b, c = y % 19, y // 100, y % 100
    h = (19 * a + b - b // 4 - (b - (b + 8) // 25 + 1) // 3 + 15) % 30
    l = (32 + 2 * (b % 4) + 2 * (c // 4) - h - c % 4) % 7
    m = (a + 11 * h + 22 * l) // 451
    return dt.date(y, (h + l - 7 * m + 114) // 31, (h + l - 7 * m + 114) % 31 + 1)


def source_days(product, day):
    """UTC days that trading day `day` reads: from the evening it opens on to the day itself."""
    first = day - DAY
    while product in CRYPTO and (first.weekday() > 4 or us_holiday(first)):
        first -= DAY
    return [first + i * DAY for i in range((day - first).days + 1)]


def missing_sources(product, day, l1, l2, accepted):
    """Source days of trading day `day` that are not there."""
    out = []
    for d in source_days(product, day):
        s = str(d)
        if s not in l1 and (product, s, "l1") not in accepted:
            out.append((s, "l1"))
        if s >= L2_LEDGER_FROM and (product, s) not in l2 and (product, s, "l2") not in accepted:
            out.append((s, "l2"))
    return out


def ready_days(product, frontier, today, l1, l2, accepted):
    """-> (consecutive complete trading days after `frontier`, first incomplete day, its missing sources)."""
    days, day = [], frontier + DAY
    while day < today:
        if day.weekday() < 5 and not (product in CRYPTO and us_holiday(day)):
            missing = missing_sources(product, day, l1, l2, accepted)
            if not missing and (product, str(day), "l1") in accepted:
                pass  # nearly the whole session is gone for good: no file instead of a one-hour stub
            elif not missing:
                days.append(day)
            elif not closed(day):
                return days, day, missing
        day += DAY
    return days, None, []


def month_spans(days):
    """Runs of one calendar month (the builder may only start a month with its own threshold file)."""
    spans = {}
    for d in days:
        spans.setdefault((d.year, d.month), []).append(d)
    return [(v[0], v[-1]) for _, v in sorted(spans.items())]


def previous_month(first):
    last = first.replace(day=1) - DAY
    return last.replace(day=1)


def quality(path):
    """(minutes, minutes without a bid) of the contract with the largest volume."""
    import pyarrow.compute as pc
    import pyarrow.parquet as pq
    t = pq.read_table(path, columns=["ric", "volume", "bid0p"], use_threads=False)
    g = t.group_by("ric", use_threads=False).aggregate([("volume", "sum")])
    ric = max(zip(g["volume_sum"].to_pylist(), g["ric"].to_pylist()), key=lambda x: x[0] or 0)[1]
    bids = t.filter(pc.equal(t["ric"], ric))["bid0p"].to_pylist()
    return len(bids), sum(1 for b in bids if not b or b != b)


def bad_day(day, got, reference):
    """Why a built day must not be published, or None. `reference`: quality of the days before."""
    rows, bookless = got
    usual = statistics.median(r for r, _ in reference) if reference else 0
    # Shortest regular session: grains on the day after Thanksgiving, 216 of 1055 minutes. A stub has one hour.
    if rows < usual * 0.15:
        return f"{day} 只有 {rows} 分钟（平常 {usual:.0f}）"
    usual_bookless = statistics.median(b / max(r, 1) for r, b in reference) if reference else 1
    if bookless / max(rows, 1) > usual_bookless + 0.1:
        return f"{day} 有 {bookless}/{rows} 分钟没有盘口"
    return None


class Job:
    def __init__(self, a):
        site = mr_config.load()
        env = mr_config.env(site)
        os.environ.update(env)
        self.dry, self.only = a.dry_run, set(a.products.split(",")) if a.products else None
        self.bin = Path(a.bin or env["MR_BIN"])
        self.repo = Path(env["MR_REPO"])
        self.lseg = Path(env["MR_LSEG_DATA"])
        self.archive = Path(site["roots"]["lseg_hdd"])
        self.staging = self.archive / "_staging" / "cme_baseline_daily"
        self.rt = self.lseg / "runtime" / "cme_baseline_daily"
        self.run_dir = self.rt / dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        self.run_dir.mkdir(parents=True)
        self.state_file = self.rt / "state.json"
        self.state = json.loads(self.state_file.read_text()) if self.state_file.exists() else {}
        for k in ("native", "hfq", "thresholds", "notified"):
            self.state.setdefault(k, {})
        self.problems = []

    # -- helpers
    def log(self, text):
        line = f"{dt.datetime.now(dt.timezone.utc):%FT%TZ} {text}"
        print(line, flush=True)
        with open(self.run_dir / "run.log", "a") as f:
            f.write(line + "\n")

    def save(self):
        tmp = self.state_file.with_suffix(".tmp")
        tmp.write_text(json.dumps(self.state, indent=1, sort_keys=True))
        os.replace(tmp, self.state_file)

    def tool(self, name, *args, check=True):
        t = time.time()
        out = self.run_dir / f"{name}.log"
        with open(out, "a") as f:
            f.write(f"$ {name} {' '.join(map(str, args))}\n")
            f.flush()
            r = subprocess.run(["nice", "-n", "10", str(self.bin / name), *map(str, args)], stdout=f,
                               stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL,
                               env={**os.environ, "POLARS_MAX_THREADS": WORKERS})
        self.log(f"{name} exit {r.returncode} {time.time() - t:.0f}s {' '.join(map(str, args))[:200]}")
        if check and r.returncode:
            raise RuntimeError(f"{name} 失败：{out.read_text().strip().splitlines()[-1][:300]}")
        return r.returncode

    def notify(self, text):
        self.log("NOTIFY " + text.replace("\n", " | "))
        if not self.dry:
            subprocess.run([str(self.bin / "dingtalk-send")], input=f"【CME 底表】{text}\n日志：{self.run_dir}\n",
                           text=True, check=False)

    def files(self, family, product):
        d = self.archive / family / self.exchange[product] / product
        return sorted(p for p in d.glob("[0-9]*.parquet") if p.stem.isdigit())

    def publish(self, family, product, days):
        """Renames staged days (and the coarse bar metadata) over the archive (same filesystem)."""
        ex = self.exchange[product]
        for d in days:
            for sub, ext in ((Path(ex), "parquet"), (Path("_bars") / ex, "json.zst")):
                src = self.staging / family / sub / product / f"{d:%Y%m%d}.{ext}"
                if src.exists():
                    dst = self.archive / family / sub / product / src.name
                    dst.parent.mkdir(parents=True, exist_ok=True)
                    os.replace(src, dst)

    def coarse(self, family, todo, hfq):
        """todo: [(product, day)] whose staged or archived `family` file is the input."""
        jobs = [{"input": str(p), "depth_audit": None, "exchange": self.exchange[prod], "product": prod,
                 "day": int(f"{d:%Y%m%d}"), "hfq": hfq}
                for prod, d in todo
                for p in [self.staging / family / self.exchange[prod] / prod / f"{d:%Y%m%d}.parquet"]]
        path = self.run_dir / f"jobs{'_hfq' if hfq else ''}.json"
        path.write_text(json.dumps(jobs))
        self.tool("cme_aggregate_baseline", "--jobs", path, "--out-root", self.staging, "--workers", WORKERS, "--execute")

    # -- steps
    def bootstrap(self, product):
        """First run: continue after the last archived day, or redo it when it is a stub of a partial build."""
        native = self.files("baseline_data_1min", product)
        reference = [quality(p) for p in native[-7:-1]]
        ok = bad_day(date(native[-1].stem), quality(native[-1]), reference) is None
        self.state["native"][product] = str(date(native[-1 if ok else -2].stem))
        self.state["hfq"][product] = str(date(self.files("baseline_data_1min_hfq", product)[-1].stem))
        self.state["thresholds"][product] = "2026-11"  # December's file was computed from an incomplete November

    def plan(self):
        l1 = json.loads((self.lseg / "runtime/lseg_daily/state.json").read_text())["delivered"]
        ledger = self.lseg / "runtime/l2_daily/done.tsv"
        l2 = {tuple(x.split("\t")) for x in ledger.read_text().splitlines()} if ledger.exists() else set()
        with open(self.repo / "data/cme_roll/accepted_source_gaps.csv") as f:
            accepted = {(r["product"], r["utc_day"], r["layer"]) for r in csv.DictReader(f)}
        today = dt.datetime.now(dt.timezone.utc).date()
        self.accepted = accepted
        self.exchange = {p.name: p.parent.name for p in (self.archive / "baseline_data_1min").glob("*/*")
                         if p.is_dir() and not p.parent.name.startswith("_") and p.name not in UNMAINTAINED}
        plan, overdue = {}, []
        for product in sorted(self.exchange):
            if self.only and product not in self.only:
                continue
            if product not in self.state["native"]:
                self.bootstrap(product)
            days, stop, missing = ready_days(product, date(self.state["native"][product]), today,
                                             set(l1.get(product, ())), l2, accepted)
            if days:
                plan[product] = days
            if stop and (today - stop).days >= OVERDUE_DAYS and self.state["notified"].get(product) != str(stop):
                overdue.append(f"{product} 停在 {stop} 前，缺 " + "、".join(f"{d[5:]} {k.upper()}" for d, k in missing))
                if not self.dry:
                    self.state["notified"][product] = str(stop)
            self.log(f"{product}: {len(days)} days {days[0] if days else ''}..{days[-1] if days else ''}"
                     + (f"; stops at {stop}, missing {missing}" if stop else ""))
        if overdue:
            self.notify("以下品种等上游数据超过 7 天：\n" + "\n".join(overdue[:30]))
        return plan

    def roll(self, plan):
        since = min(d[0] for d in plan.values()) - 5 * DAY  # late L2 of the last days before the frontier
        self.tool("cme_roll_indicators", "--products", ",".join(plan), "--since", since, "--workers", WORKERS,
                  "--database-url", os.environ.get("LSEG_OI_DATABASE_URL", DATABASE_URL))
        changed = {}
        for p, days in plan.items():
            if self.tool("cme-roll-build", "--products", p, "--end", days[-1], "--keep-history", check=False):
                text = (self.run_dir / "cme-roll-build.log").read_text().splitlines()
                why = [x for x in text if x.startswith(f"HISTORY-CHANGED {p} ")]
                if not why:
                    raise RuntimeError(f"cme-roll-build {p} 失败：{text[-1][:300]}")
                changed[p] = why[-1][:300]
        if changed:
            self.problems.append("已发布的主力会变，未写入，复权停更：\n" + "\n".join(changed.values()))
        return set(changed)

    def thresholds(self, plan):
        need = {}
        for p, days in plan.items():
            for month in sorted({f"{d:%Y-%m}" for d in days}):
                if month > self.state["thresholds"][p]:
                    need.setdefault(month, []).append(p)
        for month, products in sorted(need.items()):
            first = date(month + "-01")
            scratch = self.staging / "threshold_month"
            shutil.rmtree(scratch, ignore_errors=True)
            self.tool("cme_baseline_lseg", "--products", ",".join(products), "--start", previous_month(first), "--end",
                      first, "--overwrite", "--output-root", scratch, "--workers", WORKERS)
            shutil.rmtree(scratch)
            for p in products:
                self.state["thresholds"][p] = month
            self.save()

    def native(self, plan):
        calls = {}
        for p, days in plan.items():
            for span in month_spans(days):
                calls.setdefault(span, []).append(p)
        for (a, b), products in sorted(calls.items()):
            self.tool("cme_baseline_lseg", "--products", ",".join(products), "--start", a, "--end", b + DAY, "--overwrite",
                      "--no-write-thresholds", "--output-root", self.staging / "baseline_data_1min", "--workers", WORKERS)
        good = {}
        for p, days in plan.items():
            frontier = self.state["native"][p]
            reference = [quality(f) for f in self.files("baseline_data_1min", p) if str(date(f.stem)) <= frontier][-6:]
            for d in days:
                f = self.staging / "baseline_data_1min" / self.exchange[p] / p / f"{d:%Y%m%d}.parquet"
                if not f.exists():
                    text = f"{p} {d} 源数据齐了但没有分钟数据"
                    self.log(text + "（假日）") if us_holiday(d) else self.problems.append(text)
                    continue
                q = quality(f)
                why = bad_day(d, q, reference[-6:])
                if why:
                    self.problems.append(f"{p} {why}，停在这天前")
                    break
                reference.append(q)
                good.setdefault(p, []).append(d)
        todo = [(p, d) for p, days in good.items() for d in days]
        if todo:
            self.coarse("baseline_data_1min", todo, False)
        for p, days in good.items():
            for family in ["baseline_data_1min", *(f"baseline_data_{f}" for f in FREQS)]:
                self.publish(family, p, days)
            self.state["native"][p] = str(days[-1])
            self.log(f"published {p} {days[0]}..{days[-1]} ({len(days)} days)")
        self.save()
        return good

    def hfq(self, products):
        """HFQ of every roll day after the product's HFQ frontier, up to its native frontier."""
        if not products:
            return
        offsets = self.run_dir / "hfq_offsets.csv"
        self.tool("cme-roll-hfq-offsets", "--baseline-root", self.archive / "baseline_data_1min", "--products",
                  ",".join(products), "--export-csv", offsets)
        family = "baseline_data_1min_hfq"
        want, todo = {}, []
        with open(offsets) as f, open(self.run_dir / "hfq_todo.csv", "w", newline="") as g:
            rows = csv.DictReader(f)
            w = csv.DictWriter(g, rows.fieldnames)
            w.writeheader()
            for r in rows:
                if self.state["hfq"][r["product"]] < r["trading_day"] <= self.state["native"][r["product"]]:
                    w.writerow(r)
                    want.setdefault(r["product"], []).append((date(r["trading_day"]), bool(r["contract"])))
        if not want:
            return
        days = [d for v in want.values() for d, _ in v]
        self.tool("cme_baseline_hfq_1min", "--offsets-csv", self.run_dir / "hfq_todo.csv", "--input-root",
                  self.archive / "baseline_data_1min", "--output-root", self.staging / family, "--start", min(days),
                  "--end", max(days) + DAY, "--products", ",".join(want), "--workers", WORKERS, "--overwrite",
                  "--allow-missing-dominant")
        for p, v in want.items():
            for d, held in v:
                if (self.staging / family / self.exchange[p] / p / f"{d:%Y%m%d}.parquet").exists():
                    todo.append((p, d))
                elif held and (p, str(d), "l1") not in self.accepted:
                    self.problems.append(f"{p} {d} 主力没有分钟数据，复权缺这天")
        if todo:
            self.coarse(family, todo, True)
        for p, v in want.items():
            for fam in [family, *(f"baseline_data_{f}_hfq" for f in FREQS)]:
                self.publish(fam, p, [d for q, d in todo if q == p])
            self.state["hfq"][p] = str(v[-1][0])
            self.log(f"published hfq {p} {v[0][0]}..{v[-1][0]}")
        self.save()

    def run(self):
        plan = self.plan()
        if self.dry:
            return
        self.save()
        if plan:
            shutil.rmtree(self.staging, ignore_errors=True)
            changed = self.roll(plan)
            self.thresholds(plan)
            self.native(plan)
            self.hfq([p for p in plan if p not in changed])
            shutil.rmtree(self.staging, ignore_errors=True)
        if self.problems:
            self.notify("\n".join(self.problems[:20]))
        self.log("done")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("command", choices=["run"])
    ap.add_argument("--dry-run", action="store_true", help="only show which days are complete")
    ap.add_argument("--products")
    ap.add_argument("--bin", help="directory of the tools (default: the deployed release)")
    a = ap.parse_args()
    job = Job(a)
    lock = open(job.rt / "lock", "w")
    fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    try:
        job.run()
    except Exception as e:
        job.notify(f"任务失败：{e}")
        raise
    if job.problems:
        sys.exit(1)


if __name__ == "__main__":
    main()
