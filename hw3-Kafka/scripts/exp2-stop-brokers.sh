#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/.."

echo "Stopping one broker; watch the leader election, producer errors and consumer lag."
docker compose stop kafka-2

read -r -p "Press Enter to stop the second broker (kafka-3)... " _
docker compose stop kafka-3

read -r -p "Press Enter to start kafka-2 and kafka-3 again... " _
docker compose start kafka-2
docker compose start kafka-3

echo "Wait for ISR/leader recovery, then run scripts/verify.sh."
