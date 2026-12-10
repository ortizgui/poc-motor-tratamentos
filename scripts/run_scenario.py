#!/usr/bin/env python3
"""Cenários S0/S1/S3 — carga ponta a ponta com reconciliação e latência.

- batch: gera envelopes de 200 e publica em ingest.batch (o Loader da POC; em AWS seria
  Lambda lendo Parquet do S3).
- online: POST /v1/process na API (1 registro por request) com rampa de cadência.
- verificação: espera todo registro chegar em treatment_result, calcula latência por
  registro (t_send -> committed_at) e compara contagens com o oráculo.

Uso (dentro da rede):
  python scripts/run_scenario.py --scenario S0
  python scripts/run_scenario.py --scenario S1
  python scripts/run_scenario.py --scenario S3 --out docs/evidencias/f4
"""
from __future__ import annotations

import argparse
import json
import os
import random
import statistics
import time
import urllib.request
import uuid
from datetime import date, datetime, timezone

import boto3
import psycopg2

SQS = boto3.client(
    "sqs",
    endpoint_url=os.getenv("AWS_ENDPOINT_URL", "http://ministack:4566"),
    aws_access_key_id=os.getenv("AWS_ACCESS_KEY_ID", "test"),
    aws_secret_access_key=os.getenv("AWS_SECRET_ACCESS_KEY", "test"),
    region_name=os.getenv("AWS_DEFAULT_REGION", "us-east-1"),
)
DSN = os.getenv("PGDSN", "postgresql://motor:motor@postgres:5432/motor")
API = os.getenv("API_URL", "http://api:8080")

TODAY = date.today().isoformat()
WINDOW = datetime.now(timezone.utc).replace(minute=0, second=0, microsecond=0).isoformat()

# mix real da POC: map 35 / validate 20 / enrich 20 / aggregate 15 / dedupe 10
BATCH_TYPES = (["position"] * 25 + ["movement"] * 10 + ["payment"] * 12 + ["invoice"] * 8
               + ["customer"] * 12 + ["account"] * 8 + ["settlement_delta"] * 15 + ["custody_position"] * 10)
ONLINE_TYPES = [t for t in BATCH_TYPES if t != "settlement_delta"]  # aggregate é batch-only


def record(rng: random.Random, rtype: str, run_id: str) -> dict:
    r = {
        "event_id": str(uuid.uuid4()),
        "run_id": run_id,
        "source_system": "poc",
        "source_id": f"src-{rng.getrandbits(48):012x}",
        "business_date": TODAY,
        "source_version": rng.randint(1, 3),
        "record_type": rtype,
        "amount": round(rng.uniform(1, 500), 2),
        "payload_pad": "x" * 120,
    }
    if rtype in ("position", "movement", "settlement_delta"):
        r["account_id"] = f"acc-{rng.randint(1, 500):04d}"
        r["quantity"] = rng.randint(1, 1000)
    if rtype == "settlement_delta":
        r["asset_id"] = f"asset-{rng.randint(1, 50):03d}"
        r["window_start"] = WINDOW
    if rtype in ("customer", "account"):
        r["customer_id"] = f"cust-{rng.randint(0, 999):05d}"
        r["account_id"] = f"acc-{rng.randint(1, 500):04d}"
    return r


def wait_reconciled(run_id: str, expected: int, timeout: float) -> tuple[int, int]:
    deadline = time.time() + timeout
    n = 0
    while time.time() < deadline:
        with psycopg2.connect(DSN) as c, c.cursor() as cur:
            cur.execute("SELECT count(*) FROM treatment_result WHERE run_id = %s", (run_id,))
            n = cur.fetchone()[0]
        if n >= expected:
            return n, 0
        time.sleep(2)
    with psycopg2.connect(DSN) as c, c.cursor() as cur:
        cur.execute("SELECT count(*) FROM decision WHERE run_id = %s", (run_id,))
        decided = cur.fetchone()[0]
    return n, max(0, decided - n)


def reset(run_tag: str) -> None:
    with psycopg2.connect(DSN) as c, c.cursor() as cur:
        cur.execute("TRUNCATE decision, outbox, inbox, treatment_result, record,"
                    " aggregate_contribution, aggregate_result CASCADE")
    for q in SQS.list_queues(QueueNamePrefix="").get("QueueUrls", []):
        name = q.rsplit("/", 1)[-1]
        if not name.startswith(("ingest.", "treatment.")):
            continue
        try:
            SQS.purge_queue(QueueUrl=q)
        except Exception:
            pass


def pct(values: list[float], p: float) -> float:
    if not values:
        return 0.0
    s = sorted(values)
    k = max(0, min(len(s) - 1, int(round((p / 100) * (len(s) - 1)))))
    return s[k]


def run(scenario: str, batch_n: int, online_n: int, online_window_s: float,
        seed: int, out_dir: str | None) -> dict:
    rng = random.Random(seed)
    run_id = str(uuid.uuid4())
    reset(scenario)
    time.sleep(2)

    batch_url = SQS.get_queue_url(QueueName="ingest.batch")["QueueUrl"]
    sent_at: dict[str, float] = {}
    t_start = time.time()

    # ---- carga batch (envelopes de 200) ----
    env_size = 200
    batch_sent = 0
    envs = 0
    for i in range(0, batch_n, env_size):
        size = min(env_size, batch_n - i)
        records = []
        for _ in range(size):
            r = record(rng, rng.choice(BATCH_TYPES), run_id)
            sent_at[r["event_id"]] = time.time()
            records.append(r)
        body = json.dumps({
            "envelope_id": str(uuid.uuid4()), "run_id": run_id, "lane": "batch",
            "schema_version": "v1", "accepted_at": int(time.time() * 1000), "records": records,
        })
        SQS.send_message(QueueUrl=batch_url, MessageBody=body)
        batch_sent += size
        envs += 1
    t_batch_published = time.time()
    print(f"[{scenario}] batch publicado: {batch_sent} registros em {envs} envelopes"
          f" ({t_batch_published - t_start:.1f}s)")

    # ---- carga online (1 registro por request, rampa) ----
    online_sent_at: dict[str, float] = {}
    online_latency_api: list[float] = []
    if online_n:
        # cadência crescente (intervalo diminui): média = janela/n, começa 1,6x mais lento
        avg_interval = online_window_s / max(1, online_n)
        interval_start = avg_interval * 1.6
        interval_end = max(0.004, avg_interval * 0.4)
        for k in range(online_n):
            frac = k / max(1, online_n - 1)
            interval = interval_start + (interval_end - interval_start) * frac
            r = record(rng, rng.choice(ONLINE_TYPES), run_id)
            body = json.dumps({"run_id": run_id, "records": [r]}).encode()
            req = urllib.request.Request(API + "/v1/process", data=body,
                                        headers={"Content-Type": "application/json"})
            t0 = time.time()
            try:
                with urllib.request.urlopen(req, timeout=10) as resp:
                    resp.read()
                online_latency_api.append((time.time() - t0) * 1000)
                online_sent_at[r["event_id"]] = time.time()
            except Exception as e:
                print(f"  online falhou em {r['event_id']}: {e}")
            time.sleep(interval)

    t_sent_all = time.time()
    expected = batch_sent + len(online_sent_at)
    print(f"[{scenario}] online: {len(online_sent_at)} registros; aguardando reconciliação de {expected}...")

    done, pending = wait_reconciled(run_id, expected, timeout=1800)
    t_done = time.time()
    print(f"[{scenario}] reconciliado: {done}/{expected} (pendentes: {pending}) em {t_done - t_start:.1f}s")

    # ---- latências por registro ----
    batch_lat, online_lat, online_lat_sat = [], [], []
    t_batch_done_ms = 0.0
    with psycopg2.connect(DSN) as c, c.cursor() as cur:
        cur.execute("SELECT event_id::text, lane, (extract(epoch from committed_at)*1000)::float8"
                    " FROM treatment_result WHERE run_id = %s", (run_id,))
        rows = [(e, l, float(m)) for e, l, m in cur.fetchall()]
        batch_ends = [m for _, l, m in rows if l == "batch"]
        t_batch_done_ms = max(batch_ends) if batch_ends else 0.0

        for eid, lane, ms in rows:
            t0 = online_sent_at.get(eid) or sent_at.get(eid)
            if t0 is None:
                continue
            lat = ms - t0 * 1000
            if lane == "online":
                online_lat.append(lat)
                # só conta como "sob saturação" quem foi enviado antes do batch terminar
                if t_batch_done_ms and t0 * 1000 <= t_batch_done_ms:
                    online_lat_sat.append(lat)
            else:
                batch_lat.append(lat)

        cur.execute("SELECT treatment_code, status, count(*) FROM treatment_result"
                    " WHERE run_id = %s GROUP BY 1,2 ORDER BY 1,2", (run_id,))
        by_treatment = [{"code": r[0], "status": r[1], "n": r[2]} for r in cur.fetchall()]

        cur.execute("SELECT lane, count(*) FROM decision WHERE run_id = %s GROUP BY 1 ORDER BY 1", (run_id,))
        by_lane = {r[0]: r[1] for r in cur.fetchall()}

        cur.execute("SELECT count(*) FROM outbox WHERE published_at IS NULL")
        outbox_pending = cur.fetchone()[0]

    done = len(batch_lat) + len(online_lat)
    batch_completed_s = round(t_batch_done_ms / 1000 - t_start, 2) if t_batch_done_ms else None
    result = {
        "scenario": scenario,
        "batch_completed_s": batch_completed_s,
        "online_under_saturation": {
            "n": len(online_lat_sat),
            "p50": round(pct(online_lat_sat, 50), 1),
            "p95": round(pct(online_lat_sat, 95), 1),
            "p99": round(pct(online_lat_sat, 99), 1),
            "max": round(max(online_lat_sat or [0]), 1),
        },
        "run_id": run_id,
        "seed": seed,
        "batch_published": batch_sent,
        "online_published": len(online_sent_at),
        "expected": expected,
        "reconciled": done,
        "missing": expected - done,
        "outbox_pending": outbox_pending,
        "seconds": {"publish": round(t_batch_published - t_start, 2),
                    "total": round(t_done - t_start, 2)},
        "throughput": {
            "records_total_per_s": round(expected / max(0.001, t_done - t_start), 1),
            "batch_per_s_processing": round(
                batch_sent / max(0.001, (batch_completed_s or (t_done - t_start))), 1),
            "online_per_s": round(len(online_sent_at) / max(0.001, t_sent_all - t_start), 2),
        },
        "latency_ms": {
            "batch_p50": round(pct(batch_lat, 50), 1), "batch_p95": round(pct(batch_lat, 95), 1),
            "batch_p99": round(pct(batch_lat, 99), 1), "batch_max": round(max(batch_lat or [0]), 1),
            "online_p50": round(pct(online_lat, 50), 1), "online_p95": round(pct(online_lat, 95), 1),
            "online_p99": round(pct(online_lat, 99), 1), "online_max": round(max(online_lat or [0]), 1),
            "api_publish_p95": round(pct(online_latency_api, 95), 1),
        },
        "by_treatment": by_treatment,
        "decisions_by_lane": by_lane,
    }

    print(json.dumps({k: result[k] for k in
                      ("reconciled", "expected", "missing", "batch_completed_s",
                       "throughput", "latency_ms", "online_under_saturation")}, indent=2))

    if out_dir:
        os.makedirs(out_dir, exist_ok=True)
        path = os.path.join(out_dir, f"{scenario.lower()}.json")
        with open(path, "w") as f:
            json.dump(result, f, indent=2)
        print(f"evidência: {path}")
    return result


SCENARIOS = {
    "S0": dict(batch_n=9_700, online_n=300, online_window_s=180),
    "S1": dict(batch_n=97_000, online_n=0, online_window_s=0),
    # S2: baseline puro de latencia online, 30/s sem lote (plano v9 §7)
    "S2": dict(batch_n=0, online_n=3_000, online_window_s=100),
    "S3": dict(batch_n=97_000, online_n=3_000, online_window_s=240),
    # S3-denso: lote grande o bastante para saturar enquanto a rampa online acontece
    "S3D": dict(batch_n=200_000, online_n=3_000, online_window_s=60),
}

if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--scenario", required=True, choices=sorted(SCENARIOS))
    ap.add_argument("--seed", type=int, default=None)
    ap.add_argument("--out")
    a = ap.parse_args()
    cfg = SCENARIOS[a.scenario]
    seed = a.seed if a.seed is not None else {"S0": 40, "S1": 41, "S2": 42, "S3": 43, "S3D": 44}[a.scenario]
    r = run(a.scenario, cfg["batch_n"], cfg["online_n"], cfg["online_window_s"], seed, a.out)
    raise SystemExit(0 if r["missing"] == 0 else 1)
