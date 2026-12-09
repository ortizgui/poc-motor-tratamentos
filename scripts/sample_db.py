#!/usr/bin/env python3
"""Amostra o Postgres durante um cenário: quem está ativo e quem está esperando o quê.

Serve para separar "o motor admitiu devagar" de "o banco não acompanha".
Uso: python scripts/sample_db.py --seconds 120 --out /work/docs/evidencias/f5/db_s3d.json
"""
from __future__ import annotations

import argparse
import json
import os
import time

import psycopg2

DSN = os.getenv("PGDSN", "postgresql://motor:motor@postgres:5432/motor")
Q = """
SELECT coalesce(wait_event_type, 'CPU') AS wait_type,
       coalesce(wait_event, 'running')  AS wait_event,
       coalesce(application_name, '?')  AS app,
       count(*)                         AS n
FROM pg_stat_activity
WHERE state = 'active' AND pid <> pg_backend_pid() AND backend_type = 'client backend'
GROUP BY 1, 2, 3
"""


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--seconds", type=int, default=120)
    ap.add_argument("--out", required=True)
    a = ap.parse_args()

    samples = []
    deadline = time.time() + a.seconds
    while time.time() < deadline:
        row = {"t": round(time.time(), 2), "waits": [], "active": 0}
        try:
            with psycopg2.connect(DSN) as c, c.cursor() as cur:
                cur.execute(Q)
                for wt, we, app, n in cur.fetchall():
                    row["waits"].append({"type": wt, "event": we, "app": app, "n": n})
                    row["active"] += n
        except Exception as e:
            row["error"] = str(e)
        samples.append(row)
        time.sleep(1)

    # agrega: eventos de espera mais frequentes (ponderados por nº de backends)
    totals: dict[str, int] = {}
    lock_samples = 0
    for s in samples:
        busy = 0
        for w in s["waits"]:
            totals[f"{w['type']}/{w['event']}"] = totals.get(f"{w['type']}/{w['event']}", 0) + w["n"]
            if w["type"] in ("Lock", "LWLock", "IPC"):
                busy += w["n"]
        if busy:
            lock_samples += 1

    out = {
        "samples": len(samples),
        "samples_com_espera_de_lock": lock_samples,
        "pct_amostras_com_lock": round(100 * lock_samples / max(1, len(samples)), 1),
        "top_waits": sorted(totals.items(), key=lambda kv: -kv[1])[:10],
        "raw": samples,
    }
    with open(a.out, "w") as f:
        json.dump(out, f, indent=2)
    print(json.dumps({k: out[k] for k in ("samples", "pct_amostras_com_lock", "top_waits")}, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
