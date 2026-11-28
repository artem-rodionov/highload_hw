#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/.."

echo "SIGKILL consumer-2; watch the group rebalance in Grafana/VictoriaMetrics."
docker compose kill consumer-2

echo "Run scripts/verify.sh after the group stabilizes."
