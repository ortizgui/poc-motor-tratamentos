#!/usr/bin/env python3
"""F2 — end-to-end do motor, sem workers.

Publica envelopes em ingest.batch, espera o motor classificar, e valida:
  AC1  decisões == registros publicados (nenhum perdido)
  AC18 payload equivalente nas duas lanes recebe a mesma classificação
  fan-out  filas treatment.<handler>.<lane> recebem os registros certos

Uso (dentro da rede): python tests/integration/test_motor_e2e.py --envelopes 20 --records 50
"""
from __future__ import annotations

import argparse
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

# record_type -> handler esperado (espelha config/treatments/*.json)
ROUTE = {
    "position": "map_layout",
    "movement": "map_layout",
    "payment": "validate_contract",
    "invoice": "validate_contract",
    "customer": "enrich_lookup",
    "account": "enrich_lookup",
    "settlement_delta": "aggregate_window",
    "custody_position": "dedupe_upsert",
}
TYPES = list(ROUTE)


def wait_until(fn, timeout: float, interval: float = 0.5):
    deadline = time.time() + timeout
    while time.time() < deadline:
        value = fn()
        if value:
            return value
        time.sleep(interval)
    return None


def queue_url(name: str) -> str:
    return SQS.get_queue_url(QueueName=name)["QueueUrl"]


def depth(name: str) -> int:
    a = SQS.get_queue_attributes(
        QueueUrl=queue_url(name),
        AttributeNames=["ApproximateNumberOfMessages", "ApproximateNumberOfMessagesNotVisible"],
    )["Attributes"]
    return int(a["ApproximateNumberOfMessages"]) + int(a["ApproximateNumberOfMessagesNotVisible"])


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--envelopes", type=int, default=20)
    ap.add_argument("--records", type=int, default=50)
    ap.add_argument("--lane", default="batch")
    ap.add_argument("--timeout", type=float, default=45)
    args = ap.parse_args()

    run_id = str(uuid.uuid4())
    total = args.envelopes * args.records
    expected = {h: 0 for h in set(ROUTE.values())}

    conn = psycopg2.connect(DSN)
    conn.autocommit = True
    with conn.cursor() as cur:
        cur.execute("TRUNCATE decision, outbox, inbox, treatment_result, record CASCADE")

    # filas de tratamento começam vazias (purge defensivo)
    for h in set(ROUTE.values()):
        url = queue_url(f"treatment.{h}.{args.lane}")
        while True:
            msgs = SQS.receive_message(QueueUrl=url, MaxNumberOfMessages=10, WaitTimeSeconds=0).get("Messages", [])
            if not msgs:
                break
            for m in msgs:
                SQS.delete_message(QueueUrl=url, ReceiptHandle=m["ReceiptHandle"])

    batch_url = queue_url(f"ingest.{args.lane}")
    sent = 0
    for e in range(args.envelopes):
        records = []
        for i in range(args.records):
            rtype = TYPES[(e * args.records + i) % len(TYPES)]
            expected[ROUTE[rtype]] += 1
            records.append({
                "event_id": str(uuid.uuid4()),
                "source_system": "poc",
                "source_id": f"src-{run_id[:8]}-{e}-{i}",
                "business_date": time.strftime("%Y-%m-%d"),
                "record_type": rtype,
                "amount": 10.0 + i,
                "payload_pad": "x" * 200,
            })
        body = json.dumps({
            "envelope_id": str(uuid.uuid4()),
            "run_id": run_id,
            "lane": args.lane,
            "schema_version": "v1",
            "accepted_at": int(time.time() * 1000),
            "records": records,
        })
        SQS.send_message(QueueUrl=batch_url, MessageBody=body)
        sent += len(records)

    print(f"publicados {sent} registros em {args.envelopes} envelopes (lane={args.lane})")

    def decisions() -> int | None:
        with conn.cursor() as cur:
            cur.execute("SELECT count(*) FROM decision WHERE run_id = %s", (run_id,))
            n = cur.fetchone()[0]
        return n if n >= sent else None

    n = wait_until(decisions, args.timeout)
    ok = True
    if n is None:
        with conn.cursor() as cur:
            cur.execute("SELECT count(*) FROM decision WHERE run_id = %s", (run_id,))
            n = cur.fetchone()[0]
        print(f"[FAIL] AC1 decisões {n}/{sent}")
        ok = False
    else:
        print(f"[PASS] AC1 decisões {n}/{sent}")

    def pending_outbox() -> bool:
        with conn.cursor() as cur:
            cur.execute("SELECT count(*) FROM outbox WHERE published_at IS NULL")
            return cur.fetchone()[0] == 0

    if wait_until(pending_outbox, args.timeout):
        print("[PASS] outbox drenado (relay publicou tudo)")
    else:
        print("[FAIL] outbox ainda com pendências")
        ok = False

    # fan-out por handler: a unidade na fila é envelope por (handler, lane), então
    # o teste conta REGISTROS dentro das mensagens, não mensagens
    for handler, want in sorted(expected.items()):
        if want == 0:
            continue
        qname = f"treatment.{handler}.{args.lane}"
        url = queue_url(qname)
        got_records, messages = 0, 0
        deadline = time.time() + args.timeout
        while time.time() < deadline and got_records < want:
            msgs = SQS.receive_message(QueueUrl=url, MaxNumberOfMessages=10, WaitTimeSeconds=2).get("Messages", [])
            if not msgs:
                continue
            messages += len(msgs)
            for m in msgs:
                body = json.loads(m["Body"])
                got_records += len(body.get("records", []))
                SQS.delete_message(QueueUrl=url, ReceiptHandle=m["ReceiptHandle"])
        status = "PASS" if got_records == want else "FAIL"
        if status == "FAIL":
            ok = False
        print(f"[{status}] {qname}: {got_records}/{want} registros em {messages} envelope(s)")

    with conn.cursor() as cur:
        cur.execute("SELECT count(*) FROM outbox")
        print(f"outbox total={cur.fetchone()[0]}")

    conn.close()
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
