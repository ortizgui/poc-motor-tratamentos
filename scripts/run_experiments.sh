#!/usr/bin/env bash
# Experimentos: S5 (reserva de concorrência no motor) e S9 (T2 x T1) e S10 (T3 por lane).
# Uso: ./scripts/run_experiments.sh [s5|s9|t3|tudo]
set -euo pipefail
cd "$(dirname "$0")/.."
OUT=docs/evidencias/f5
BASE="-f docker-compose.yml -f docker-compose.app.yml"
mkdir -p "$OUT"

run_scenario() { # $1 cenário, $2 nome do arquivo
  docker exec mt-tools sh -lc "cd /work && mkdir -p $OUT && python scripts/run_scenario.py --scenario $1 --out $OUT"
  lower=$(printf "%s" "$1" | tr "[:upper:]" "[:lower:]")
  docker cp "mt-tools:/work/$OUT/${lower}.json" "$OUT/$2.json"
}
WHAT="${1:-tudo}"
T2="worker-map worker-validate worker-enrich worker-aggregate worker-dedupe"

if [[ "$WHAT" == "s5" || "$WHAT" == "tudo" ]]; then
  echo "== S5: motor sem reserva (1 online / 5 batch) sob saturação (S3D)"
  docker compose $BASE -f docker-compose.s5.yml up -d --force-recreate motor
  sleep 8
  run_scenario S3D s3d_sem_reserva
  echo "== restaurando reserva 4/2"
  docker compose $BASE up -d --force-recreate motor
  sleep 8
fi

if [[ "$WHAT" == "t3" || "$WHAT" == "tudo" ]]; then
  echo "== S10: T3 (workers online dedicados) sob saturação (S3D)"
  docker compose $BASE stop $T2
  docker compose $BASE -f docker-compose.t3.yml up -d
  sleep 12
  run_scenario S3D s3d_t3
  echo "== restaurando T2"
  docker compose $BASE -f docker-compose.t3.yml stop
  docker compose $BASE up -d $T2
  sleep 8
fi

if [[ "$WHAT" == "s9" || "$WHAT" == "tudo" ]]; then
  echo "== S9: T1 (um processo com todos os handlers) em S1"
  docker compose $BASE stop $T2
  docker compose $BASE -f docker-compose.t1.yml up -d worker-all
  sleep 10
  run_scenario S1 s1_t1
  docker compose $BASE -f docker-compose.t1.yml stop worker-all
  docker compose $BASE up -d $T2
  sleep 8
fi
