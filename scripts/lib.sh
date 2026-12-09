#!/usr/bin/env bash
# Ajudantes para o ambiente com daemon aninhado:
#   - bind mount do repo não atravessa -> código vai por `docker cp`
#   - porta publicada não é alcançável do cliente -> scripts rodam DENTRO da rede
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."

mt_sync() { # espelha o repo para /work no container tools
  docker compose up -d tools >/dev/null
  docker exec mt-tools mkdir -p /work
  for d in config scripts sql src tests docs; do
    [ -e "$d" ] && docker cp "$d" "mt-tools:/work/" >/dev/null
  done
  docker cp Makefile mt-tools:/work/ >/dev/null 2>&1 || true
  docker cp .env mt-tools:/work/.env >/dev/null 2>&1 || true
}

mt_deps() {
  docker exec mt-tools sh -lc 'command -v python >/dev/null && python -c "import boto3" 2>/dev/null || pip install -q boto3 psycopg2-binary' >&2
}

mt_run() { mt_sync; mt_deps; docker exec -e PGPASSWORD=motor mt-tools sh -lc "cd /work && $*"; }

mt_db() { # aplica o schema via psql dentro do postgres
  docker cp sql/. mt-postgres:/tmp/sql/ >/dev/null
  docker exec mt-postgres sh -lc 'for f in /tmp/sql/*.sql; do echo "== $f"; psql -v ON_ERROR_STOP=1 -U motor -d motor -f "$f" || exit 1; done'
}
