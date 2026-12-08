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
  git -C "$repo" archive "$commit" scripts/usstock_replay_server.py scripts/usstock_aggregate_baseline.py deploy/usstock-replay-requirements.txt | tar -x -C "$staging"
  "$deploy/venv/bin/python" -m pip install -r "$staging/deploy/usstock-replay-requirements.txt"
  mv -T "$staging" "$release"
  trap - EXIT
fi
ln -sfn "releases/$commit" "$deploy/current.new"
mv -T "$deploy/current.new" "$deploy/current"
printf '%s\n' "$release"
