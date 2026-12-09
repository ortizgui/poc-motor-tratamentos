#!/usr/bin/env bash
# Experimentos de comparação: S5 (reserva de concorrência) e S9 (T1 x T2).
# Uso: ./scripts/run_experiments.sh [s5|s9|tudo]
set -euo pipefail
cd "$(dirname "$0")/.."
OUT=docs/evidencias/f5
mkdir -p "$OUT"
BASE="-f docker-compose.yml -f docker-compose.app.yml"
WHAT="${1:-tudo}"

run_scenario() { # $1 = cenário, $2 = arquivo de saída
  docker exec mt-tools sh -lc "cd /work && python scripts/run_scenario.py --scenario $1 --out /work/$OUT" \
    | tee "$OUT/$2.log"
}

if [[ "$WHAT" == "s5" || "$WHAT" == "tudo" ]]; then
  echo "== S5: sem reserva por lane (1 online / 5 batch)"
  docker compose $BASE -f docker-compose.s5.yml up -d --force-recreate motor
  sleep 8
  run_scenario S3 s3_sem_reserva
  cp "$OUT/s3.json" "$OUT/s3_sem_reserva.json"
  echo "== restaurando reserva 4/2"
  docker compose $BASE up -d --force-recreate motor
  sleep 8
fi

if [[ "$WHAT" == "s9" || "$WHAT" == "tudo" ]]; then
  echo "== S9: topologia T1 (um processo, todos os handlers)"
  docker compose $BASE stop worker-map worker-validate worker-enrich worker-aggregate worker-dedupe
  docker compose $BASE -f docker-compose.t1.yml up -d worker-all
  sleep 10
  run_scenario S1 s1_t1
  cp "$OUT/s1.json" "$OUT/s1_t1.json"
  echo "== restaurando T2"
  docker compose $BASE -f docker-compose.t1.yml stop worker-all
  docker compose $BASE up -d worker-map worker-validate worker-enrich worker-aggregate worker-dedupe
  sleep 8
fi
