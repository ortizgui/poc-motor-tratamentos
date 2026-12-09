#!/usr/bin/env python3
"""F1 — gate de escrita no Postgres.

Compara três caminhos de gravação com o mesmo conjunto de tabelas que o fluxo real escreve por
evento (decision + outbox + inbox + record + treatment_result):

  naive_tx    BEGIN por lote, execute_values em cada tabela
  copy_merge  COPY para staging TEMP + INSERT..SELECT ON CONFLICT (plano recomendado)
  copy_direct COPY só na record (referência do teto do banco, sem inbox/outbox)

Gera dados **por lote** (streaming) para não estourar a memória do container. Mede rows/s e WAL.
3 rodadas por tamanho, mediana.

Uso (dentro da rede do compose):
    python -u scripts/bench_write.py --sizes 10000,100000,300000 --rounds 3 --batch 2000
"""
from __future__ import annotations

import argparse
import csv
import io
import json
import os
import random
import statistics
import time
import uuid
from datetime import date

import psycopg2
import psycopg2.extras

DSN = os.getenv("PGDSN", "postgresql://motor:motor@postgres:5432/motor")
BUSINESS_DATE = date.today()
BASE_SEED = 42


def gen_chunk(count: int, offset: int) -> list[dict]:
    """Lote determinístico: mesma seed + offset => mesma massa entre estratégias e rodadas."""
    rnd = random.Random(BASE_SEED + offset)
    rows = []
    for i in range(offset, offset + count):
        rid = uuid.UUID(int=rnd.getrandbits(128))
        rows.append({
            "event_id": str(rid),
            "envelope_id": str(uuid.UUID(int=rnd.getrandbits(128))),
            "source_id": f"src-{i:09d}",
            "amount": round(rnd.uniform(1, 10000), 2),
            "payload": json.dumps({"i": i, "k": f"k{rnd.randint(0, 999)}", "pad": "x" * 380}),
            "handler": rnd.choice(["map_layout", "validate_contract", "enrich_lookup",
                                   "aggregate_window", "dedupe_upsert"]),
        })
    return rows


def chunks(total: int, batch: int):
    for start in range(0, total, batch):
        yield gen_chunk(min(batch, total - start), start)


def truncate(conn) -> None:
    with conn.cursor() as cur:
        cur.execute("TRUNCATE decision, outbox, inbox, treatment_result, record CASCADE")
    conn.commit()


def wal_bytes(conn) -> int:
    with conn.cursor() as cur:
        cur.execute("SELECT pg_current_wal_lsn()")
        lsn = cur.fetchone()[0]
    return int(str(lsn).replace("/", ""), 16)


def copy_in(cur, table: str, columns: list[str], rows: list[tuple]) -> None:
    buf = io.StringIO()
    for r in rows:
        buf.write("\t".join("\\N" if v is None else str(v).replace("\t", " ").replace("\n", " ") for v in r))
        buf.write("\n")
    buf.seek(0)
    cur.copy_expert(f"COPY {table} ({', '.join(columns)}) FROM STDIN", buf)


def strategy_naive(conn, total: int, batch: int, run_id: str) -> int:
    written = 0
    for chunk in chunks(total, batch):
        with conn.cursor() as cur:
            cur.execute("BEGIN")
            psycopg2.extras.execute_values(cur,
                "INSERT INTO inbox (event_id, run_id, handler) VALUES %s",
                [(r["event_id"], run_id, r["handler"]) for r in chunk])
            psycopg2.extras.execute_values(cur,
                "INSERT INTO decision (event_id, run_id, lane, treatment_code, treatment_version, handler, config_version)"
                " VALUES %s",
                [(r["event_id"], run_id, "batch", r["handler"], 1, r["handler"], 1) for r in chunk])
            psycopg2.extras.execute_values(cur,
                "INSERT INTO outbox (event_id, envelope_id, queue_name, lane, payload) VALUES %s",
                [(r["event_id"], r["envelope_id"], f"treatment.{r['handler']}.batch", "batch",
                  json.dumps({"event_id": r["event_id"]})) for r in chunk])
            psycopg2.extras.execute_values(cur,
                "INSERT INTO record (record_uid, run_id, source_system, source_id, business_date,"
                " treatment_code, treatment_version, lane, amount, payload)"
                " VALUES %s ON CONFLICT (source_system, source_id, business_date) DO UPDATE SET amount = EXCLUDED.amount",
                [(r["event_id"], run_id, "poc", r["source_id"], BUSINESS_DATE, r["handler"], 1, "batch",
                  r["amount"], r["payload"]) for r in chunk])
            psycopg2.extras.execute_values(cur,
                "INSERT INTO treatment_result (event_id, run_id, treatment_code, treatment_version, lane, status)"
                " VALUES %s",
                [(r["event_id"], run_id, r["handler"], 1, "batch", "committed") for r in chunk])
            cur.execute("COMMIT")
        conn.commit()
        written += len(chunk)
    return written


def strategy_copy_merge(conn, total: int, batch: int, run_id: str) -> int:
    written = 0
    for chunk in chunks(total, batch):
        with conn.cursor() as cur:
            cur.execute("BEGIN")
            # staging TEMP sem constraints/defaults: recebe só o que o worker produz
            cur.execute("CREATE TEMP TABLE IF NOT EXISTS stg_inbox (event_id uuid, run_id uuid, handler text) ON COMMIT DROP")
            cur.execute("CREATE TEMP TABLE IF NOT EXISTS stg_decision (event_id uuid, run_id uuid, lane text,"
                        " treatment_code text, treatment_version int, handler text, config_version bigint) ON COMMIT DROP")
            cur.execute("CREATE TEMP TABLE IF NOT EXISTS stg_outbox (event_id uuid, envelope_id uuid,"
                        " queue_name text, lane text, payload jsonb) ON COMMIT DROP")
            cur.execute("CREATE TEMP TABLE IF NOT EXISTS stg_record (record_uid uuid, run_id uuid, source_system text,"
                        " source_id text, business_date date, treatment_code text, treatment_version int, lane text,"
                        " amount numeric(18,2), payload jsonb) ON COMMIT DROP")
            cur.execute("CREATE TEMP TABLE IF NOT EXISTS stg_result (event_id uuid, run_id uuid, treatment_code text,"
                        " treatment_version int, lane text, status text) ON COMMIT DROP")

            copy_in(cur, "stg_inbox", ["event_id", "run_id", "handler"],
                    [(r["event_id"], run_id, r["handler"]) for r in chunk])
            copy_in(cur, "stg_decision",
                    ["event_id", "run_id", "lane", "treatment_code", "treatment_version", "handler", "config_version"],
                    [(r["event_id"], run_id, "batch", r["handler"], 1, r["handler"], 1) for r in chunk])
            copy_in(cur, "stg_outbox", ["event_id", "envelope_id", "queue_name", "lane", "payload"],
                    [(r["event_id"], r["envelope_id"], f"treatment.{r['handler']}.batch", "batch",
                      json.dumps({"event_id": r["event_id"]})) for r in chunk])
            copy_in(cur, "stg_record",
                    ["record_uid", "run_id", "source_system", "source_id", "business_date",
                     "treatment_code", "treatment_version", "lane", "amount", "payload"],
                    [(r["event_id"], run_id, "poc", r["source_id"], BUSINESS_DATE, r["handler"], 1,
                      "batch", r["amount"], r["payload"]) for r in chunk])
            copy_in(cur, "stg_result", ["event_id", "run_id", "treatment_code", "treatment_version", "lane", "status"],
                    [(r["event_id"], run_id, r["handler"], 1, "batch", "committed") for r in chunk])

            # INSERT com colunas explícitas: defaults (timestamps, serial, attempts) voltam a valer
            cur.execute("INSERT INTO inbox (event_id, run_id, handler)"
                        " SELECT event_id, run_id, handler FROM stg_inbox ON CONFLICT DO NOTHING")
            cur.execute("INSERT INTO decision (event_id, run_id, lane, treatment_code, treatment_version, handler, config_version)"
                        " SELECT event_id, run_id, lane, treatment_code, treatment_version, handler, config_version"
                        " FROM stg_decision ON CONFLICT DO NOTHING")
            cur.execute("INSERT INTO outbox (event_id, envelope_id, queue_name, lane, payload)"
                        " SELECT event_id, envelope_id, queue_name, lane, payload FROM stg_outbox")
            cur.execute("INSERT INTO record (record_uid, run_id, source_system, source_id, business_date,"
                        " treatment_code, treatment_version, lane, amount, payload)"
                        " SELECT record_uid, run_id, source_system, source_id, business_date,"
                        " treatment_code, treatment_version, lane, amount, payload FROM stg_record"
                        " ON CONFLICT (source_system, source_id, business_date) DO UPDATE SET amount = EXCLUDED.amount")
            cur.execute("INSERT INTO treatment_result (event_id, run_id, treatment_code, treatment_version,"
                        " lane, status) SELECT event_id, run_id, treatment_code, treatment_version, lane, status"
                        " FROM stg_result ON CONFLICT DO NOTHING")
            cur.execute("COMMIT")
        conn.commit()
        written += len(chunk)
    return written


def strategy_copy_direct(conn, total: int, batch: int, run_id: str) -> int:
    written = 0
    for chunk in chunks(total, batch):
        with conn.cursor() as cur:
            cur.execute("BEGIN")
            copy_in(cur, "record",
                    ["record_uid", "run_id", "source_system", "source_id", "business_date",
                     "treatment_code", "treatment_version", "lane", "amount", "payload"],
                    [(r["event_id"], run_id, "poc", r["source_id"], BUSINESS_DATE, r["handler"], 1,
                      "batch", r["amount"], r["payload"]) for r in chunk])
            cur.execute("COMMIT")
        conn.commit()
        written += len(chunk)
    return written


STRATEGIES = {
    "naive_tx": strategy_naive,
    "copy_merge": strategy_copy_merge,
    "copy_direct": strategy_copy_direct,
}


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--sizes", default="10000,100000,300000")
    ap.add_argument("--rounds", type=int, default=3)
    ap.add_argument("--batch", type=int, default=2000)
    ap.add_argument("--out", default="docs/evidencias/f1/bench_write.csv")
    ap.add_argument("--only", default="", help="lista de estratégias separada por vírgula")
    args = ap.parse_args()

    sizes = [int(s) for s in args.sizes.split(",")]
    strategies = {k: v for k, v in STRATEGIES.items() if not args.only or k in args.only.split(",")}
    results = []

    conn = psycopg2.connect(DSN)
    conn.autocommit = False
    print(f"batch={args.batch} rounds={args.rounds} sizes={sizes} strategies={list(strategies)}", flush=True)

    for n in sizes:
        for name, fn in strategies.items():
            for rnd in range(1, args.rounds + 1):
                run_id = str(uuid.uuid4())
                truncate(conn)
                w0 = wal_bytes(conn)
                t0 = time.perf_counter()
                done = fn(conn, n, args.batch, run_id)
                dur = time.perf_counter() - t0
                w1 = wal_bytes(conn)
                rate = done / dur if dur else 0
                results.append({"size": n, "strategy": name, "round": rnd, "rows": done,
                                "seconds": round(dur, 3), "rows_per_s": round(rate, 1),
                                "wal_mb": round((w1 - w0) / 1024 / 1024, 1)})
                print(f"{n:>7} {name:12} r{rnd} {done:>7} rows {dur:7.2f}s {rate:9.1f} rows/s "
                      f"wal={(w1 - w0) / 1024 / 1024:7.1f} MB", flush=True)

                # grava parcial: se a rodada cair, o medido não se perde
                with open(args.out, "w", newline="", encoding="utf-8") as fh:
                    wr = csv.DictWriter(fh, fieldnames=list(results[0].keys()))
                    wr.writeheader()
                    wr.writerows(results)

    print("\n== mediana por estratégia", flush=True)
    for n in sizes:
        for name in strategies:
            vals = [r["rows_per_s"] for r in results if r["size"] == n and r["strategy"] == name]
            print(f"{n:>7} {name:12} mediana {statistics.median(vals):9.1f} rows/s (n={len(vals)})", flush=True)
    conn.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
