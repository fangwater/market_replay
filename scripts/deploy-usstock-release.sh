#!/usr/bin/env bash
set -euo pipefail

repo="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
deploy=/mnt/nvme-raid0-28t/fanghaizhou/usstock_replay_deploy
commit=$(git -C "$repo" rev-parse --verify "${1:-HEAD}^{commit}")
release="$deploy/releases/$commit"
mkdir -p "$deploy/releases"
if [[ ! -x "$deploy/venv/bin/python" ]]; then
  /mnt/nvme-raid0-28t/fanghaizhou/miniforge3/bin/python3 -m venv "$deploy/venv"
fi
if [[ ! -d "$release" ]]; then
  staging=$(mktemp -d "$deploy/releases/.building.XXXXXXXX")
  trap 'rm -r -- "$staging"' EXIT
  git -C "$repo" archive "$commit" scripts/usstock_replay_server.py scripts/usstock_aggregate_baseline.py scripts/mr_config.py \
    scripts/usstock_raw_daily.py scripts/usstock_raw_hfq.py scripts/usstock_actions.py deploy/usstock-replay-requirements.txt | tar -x -C "$staging"
  "$deploy/venv/bin/python" -m pip install -r "$staging/deploy/usstock-replay-requirements.txt"
  # RAW daily binaries, built from a clean worktree of the same commit (never target/release).
  src="$deploy/src/$commit"
  rm -rf "$src"
  mkdir -p "$deploy/src"
  git -C "$repo" worktree add --detach "$src" "$commit" >/dev/null
  trap 'git -C "$repo" worktree remove --force "$src" >/dev/null 2>&1 || true; rm -r -- "$staging"' EXIT
  export LIBCLANG_PATH="${LIBCLANG_PATH:-$HOME/libclang-shim}" CARGO_TARGET_DIR=/mnt/nvme-raid0-28t/fanghaizhou/cargo-target/usstock_replay_deploy
  if [[ -z ${BINDGEN_EXTRA_CLANG_ARGS:-} ]]; then
    export BINDGEN_EXTRA_CLANG_ARGS="-isystem $(gcc -print-file-name=include)"
  fi
  (cd "$src" && nice cargo build --release --locked -p usstock_lseg_raw_replay -p usstock_aggregate_baseline --bins \
    && nice cargo build --release --locked -p usstock_replay --bin usstock_baseline_hfq_1min)
  mkdir -p "$staging/bin"
  for bin in usstock_lseg_raw_replay usstock_lseg_raw_partition usstock_lseg_raw_rocksdb usstock_lseg_raw_verify \
      usstock_lseg_raw_export usstock_lseg_raw_correction_audit usstock_aggregate_baseline usstock_baseline_hfq_1min; do
    cp -p "$CARGO_TARGET_DIR/release/$bin" "$staging/bin/"
  done
  git -C "$repo" worktree remove --force "$src" >/dev/null
  mv -T "$staging" "$release"
  trap - EXIT
fi
ln -sfn "releases/$commit" "$deploy/current.new"
mv -T "$deploy/current.new" "$deploy/current"
printf '%s\n' "$release"
