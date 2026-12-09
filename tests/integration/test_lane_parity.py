#!/usr/bin/env python3
"""AC18 — paridade de classificação entre lanes + contrato negativo.

Publica o mesmo conjunto de tipos de registro nas duas lanes e verifica:
  * para todo tipo elegível nas duas lanes, treatment_code E treatment_version são idênticos
  * settlement_delta (allowed_lanes=[batch]) publicado em online NÃO é classificado (unrouted)

Uso (dentro da rede): python tests/integration/test_lane_parity.py
"""
from __future__ import annotations

import json
import os
import time
import uuid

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

TYPES = ["position", "movement", "payment", "invoice", "customer", "account",
         "settlement_delta", "custody_position"]


def main() -> int:
    run_id = str(uuid.uuid4())
    conn = psycopg2.connect(DSN)
    conn.autocommit = True
    with conn.cursor() as cur:
        cur.execute("TRUNCATE decision, outbox, inbox, treatment_result, record CASCADE")

    by_lane = {"batch": {}, "online": {}}
    for lane in ("batch", "online"):
        url = SQS.get_queue_url(QueueName=f"ingest.{lane}")["QueueUrl"]
        records = []
        for t in TYPES:
            eid = str(uuid.uuid4())
            by_lane[lane][eid] = t
            records.append({
                "event_id": eid,
                "source_system": "poc",
                "source_id": f"{lane}-{t}",
                "business_date": time.strftime("%Y-%m-%d"),
                "record_type": t,
                "amount": 10.0,
            })
        SQS.send_message(QueueUrl=url, MessageBody=json.dumps({
            "envelope_id": str(uuid.uuid4()), "run_id": run_id, "lane": lane,
            "schema_version": "v1", "accepted_at": int(time.time() * 1000),
            "records": records,
        }))

    def wait_decisions(expected: int, timeout: float = 40) -> None:
        deadline = time.time() + timeout
        while time.time() < deadline:
            with conn.cursor() as cur:
                cur.execute("SELECT count(*) FROM decision WHERE run_id = %s", (run_id,))
                if cur.fetchone()[0] >= expected:
                    return
            time.sleep(0.5)

    wait_decisions(15)  # 8 batch + 7 online elegíveis

    with conn.cursor() as cur:
        cur.execute("SELECT event_id::text, treatment_code, treatment_version, lane FROM decision WHERE run_id = %s", (run_id,))
        decided = {row[0]: (row[1], row[2], row[3]) for row in cur.fetchall()}

    ok = True
    per_type = {}
    for lane, mapping in by_lane.items():
        for eid, t in mapping.items():
            per_type.setdefault(t, {})[lane] = decided.get(eid)

    print("tipo                batch                  online")
    for t in TYPES:
        b = per_type[t].get("batch")
        o = per_type[t].get("online")
        fb = f"{b[0]} v{b[1]}" if b else "— (unrouted)"
        fo = f"{o[0]} v{o[1]}" if o else "— (unrouted)"
        print(f"{t:20} {fb:22} {fo}")

    for t in TYPES:
        b, o = per_type[t].get("batch"), per_type[t].get("online")
        if t == "settlement_delta":
            if o is not None:
                print(f"[FAIL] {t}: classificado na lane online (deveria ser unrouted)")
                ok = False
            elif b is None:
                print(f"[FAIL] {t}: não classificado na lane batch")
                ok = False
            else:
                print(f"[PASS] {t}: batch={b[0]} · online unrouted (contrato negativo)")
            continue
        if b is None or o is None:
            print(f"[FAIL] {t}: falta decisão em alguma lane (batch={b}, online={o})")
            ok = False
        elif (b[0], b[1]) != (o[0], o[1]):
            print(f"[FAIL] {t}: divergência batch={b} online={o}")
            ok = False
        else:
            print(f"[PASS] {t}: mesma classificação {b[0]} v{b[1]} nas duas lanes")

    conn.close()
    print("PARIDADE OK" if ok else "PARIDADE FALHOU")
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
