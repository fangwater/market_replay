#!/bin/sh
set -eu
PROJECT_ROOT=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
cd "$PROJECT_ROOT"
# This host (MR_HOST from market-replay-server) may call the MCP.
export EXCHANGE_MCP_ALLOWED_HOSTS="${EXCHANGE_MCP_ALLOWED_HOSTS:-${MR_HOST:-}}"
exec "${EXCHANGE_MCP_PYTHON:-$PROJECT_ROOT/.venv-mcp/bin/python}" -m exchange_mcp.server
