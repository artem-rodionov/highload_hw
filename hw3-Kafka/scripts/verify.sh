#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/.."

if [[ "${1:-}" == "--local" ]]; then
  shift
  cd verify
  exec go run ./cmd/verify "$@"
fi

exec docker compose run --rm verify "$@"
