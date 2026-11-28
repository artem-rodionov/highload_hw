#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/.."

cat <<'EOF'
This starts a clean run with KEY_MODE=none.
It runs `docker compose down -v`, which DELETES the Postgres/Kafka volumes.
EOF

read -r -p "Continue? [y/N] " answer
if [[ "${answer}" != "y" && "${answer}" != "Y" ]]; then
  echo "Aborted."
  exit 1
fi

docker compose down -v
KEY_MODE=none docker compose up -d --build

echo "Wait until the producers and consumers are running, then run scripts/verify.sh."
echo "Compare the order-violations counter with the KEY_MODE=user_id run."
