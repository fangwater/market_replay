#!/usr/bin/env bash
# Daily L2 250 ms for the newest UTC days (server job `l2-daily`):
#   download the new Normalized LL2 daily packages -> wash into the day RocksDBs -> deliver parquet to the
#   delivery tree -> incremental catalog update -> record the washed sources.
# Upstream files arrive up to weeks late and out of order, so there is no date watermark: done.tsv lists the
# (product, day) files already washed AND delivered, every run lists the upstream directories and processes
# whatever is there and not done yet (l2_pending.py). Files still missing after 5 days are pushed once.
# Only failures and missing files are pushed (DingTalk).
# One-off backfill limits (8 workers) are NOT used here: the daily job runs with the default 2.
set -uo pipefail
# Roots from config/market_replay.toml (MR_* is set by market-replay-server).
[[ -n "${MR_BIN:-}" ]] || eval "$(python3 "$(dirname "$0")/../mr_config.py" env)"
BIN=${BIN:-$MR_BIN}
REPO=$MR_REPO
RT=$MR_LSEG_DATA/runtime/l2_daily
DBROOT=/mnt/hdd-raid5-72t/fanghaizhou/lseg_data/l2_db
LSEG=$MR_LSEG_DELIVERY
ART=$MR_LSEG_DATA/artifacts
mkdir -p "$RT"
RUN="$RT/$(date -u +%Y%m%dT%H%M%SZ)"
mkdir -p "$RUN"
LOG="$RUN/run.log"
notify() { printf '%s\n' "$1" | "$BIN/dingtalk-send" || true; }
fail() { notify "【L2 每日】$1
日志：$RUN"; echo "FAILED: $1" >> "$LOG"; exit 1; }
log() { echo "$(date -u +%FT%TZ) $*" >> "$LOG"; }

DONE="$RT/done.tsv"
NOTIFIED="$RT/overdue_notified.tsv"
LOOKBACK_DAYS=${LOOKBACK_DAYS:-45}
FIRST_DAY=2026-11-23   # earlier days were washed and delivered before done.tsv existed
END=$(date -u -d "yesterday" +%F)
START=$(date -u -d "$END - $LOOKBACK_DAYS days" +%F)
[ "$START" \< "$FIRST_DAY" ] && START=$FIRST_DAY

PLAN=$(python3 -I "$REPO/scripts/lseg/l2_pending.py" plan --done "$DONE" --notified "$NOTIFIED" \
  --from "$START" --to "$END" --out "$RUN" 2> "$RUN/plan.err") || fail "上游 L2 目录读取失败：$(tail -n 1 "$RUN/plan.err" | cut -c1-200)"
log "$START..$END: $PLAN"

if [ -s "$RUN/overdue.tsv" ]; then
  notify "【L2 每日】上游超过 5 天还没有这些文件（到了会自动补）
$(awk -F'\t' '{d[$1]=d[$1]" "substr($2,6)} END{for(p in d) print p":"d[p]}' "$RUN/overdue.tsv" | sort | head -n 30)"
  python3 -I "$REPO/scripts/lseg/l2_pending.py" notified --run "$RUN" --notified "$NOTIFIED"
fi
[ -s "$RUN/groups.tsv" ] || { log "nothing to do"; exit 0; }

# download everything first (one settle pause), then wash and deliver each run of consecutive days
ERR=0; GOT=0; G=0
while IFS=$'\t' read -r _ _ DAYS PRODUCTS; do
  G=$((G + 1))
  SETTLE_MINUTES=60 nice -n 10 "$REPO/scripts/lseg/fetch_normalised_ll2.sh" "$PRODUCTS" "$DAYS" > "$RUN/fetch.$G.log" 2>&1 < /dev/null
  GOT=$((GOT + $(grep -c '^GOT' "$RUN/fetch.$G.log")))
  ERR=$((ERR + $(grep -c '^ERR\|^DIFF' "$RUN/fetch.$G.log")))
done < "$RUN/groups.tsv"
log "fetched $GOT files, $ERR errors, $(cat "$RUN"/fetch.*.log | grep -c '^WAIT') not settled yet"
[ "$ERR" -gt 0 ] && notify "【L2 每日】有 $ERR 个文件下载失败（其余照常处理）
日志：$RUN"
grep -qh '^GOT\|^HAVE' "$RUN"/fetch.*.log || { log "no file on disk yet"; exit 0; }
# the wash skips files younger than 10 minutes
[ "$GOT" -gt 0 ] && { log "waiting 11 minutes for the downloads to settle"; sleep 660; }

python3 -I "$REPO/scripts/lseg/l2_exchange_map.py" ALL --plan "$ART/tas_status_20261109/plan.json" \
  --ric-catalog "$ART/lseg_exchange_groups_20261109/ric_catalog.csv" --venue-overrides "$ART/venue_overrides/venue_overrides.csv" \
  --conflicts "$RUN/exchange_conflicts.tsv" \
  > "$RUN/exchange_map.tsv" 2> "$RUN/exchange_map.err" || fail "交易所映射生成失败"

G=0
while IFS=$'\t' read -r FROM TO _ _; do
  G=$((G + 1))
  nice -n 10 "$BIN/lseg_l2_slice" backfill --packages none --daily-start "$FROM" --daily-end "$TO" --db-root "$DBROOT" \
    --workers 2 --producers 2 --sst-zstd-level 6 --progress "$RUN/wash_progress.json" --gaps "$RUN/wash_gaps.$G.json" --no-gate \
    >> "$RUN/wash.log" 2>> "$RUN/wash.err" < /dev/null || fail "洗库失败：$(tail -n 2 "$RUN/wash.err" | cut -c1-200)"
  log "wash $FROM..$TO: $(tail -n 1 "$RUN/wash.log" | cut -c1-200)"

  nice -n 10 "$BIN/lseg_l2_slice" deliver --db-root "$DBROOT" --exchange-map "$RUN/exchange_map.tsv" \
    --exchange-conflicts "$RUN/exchange_conflicts.tsv" --from "$FROM" --to "$TO" --extract-workers 2 --publish-threads 8 \
    --batch-files 3000 --staging "$MR_LSEG_DATA/runtime/l2_deliver_stage/daily" \
    --progress "$RUN/deliver_progress.json" --ric-years-out "$RUN/ric_years.$G.tsv" --allow-mixed --no-gate \
    > "$RUN/deliver.$G.json" 2> "$RUN/deliver.err" < /dev/null || fail "交付失败：$(tail -n 2 "$RUN/deliver.err" | cut -c1-200)"
  PROBLEMS=$(python3 -I -c "import json,sys;t=open('$RUN/deliver.$G.json').read();print(json.loads(t[t.index('{'):]).get('problems',0))" 2>/dev/null || echo "?")
  log "deliver $FROM..$TO: problems=$PROBLEMS"
  [ "$PROBLEMS" != "0" ] && notify "【L2 每日】交付有 $PROBLEMS 个问题（见 lseg/meta/problems/l2_deliver）
日志：$RUN"

  if [ -s "$RUN/ric_years.$G.tsv" ]; then
    "$BIN/lseg_catalog" l2-sync --ric-years "$RUN/ric_years.$G.tsv" >> "$LOG" 2>&1 < /dev/null || fail "目录索引更新失败"
  fi
done < "$RUN/groups.tsv"
log "done.tsv: +$(python3 -I "$REPO/scripts/lseg/l2_pending.py" commit --done "$DONE" --run "$RUN") files"

python3 -I "$REPO/scripts/lseg/l2_washed_sources.py" --out "$RUN/l2_sources.sqlite" >> "$LOG" 2>&1 \
  && python3 -I "$REPO/scripts/lseg/l2_washed_sources.py" --publish "$RUN/l2_sources.sqlite" --replace >> "$LOG" 2>&1 \
  || notify "【L2 每日】洗过的源记录没更新成功（数据已交付）
日志：$RUN"
log "done"
find "$RT" -maxdepth 1 -type d -name '20*' -mtime +14 -exec rm -rf {} + 2>/dev/null
