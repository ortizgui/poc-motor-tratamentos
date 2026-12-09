#!/usr/bin/env python3
"""F3 — workers: inbox + efeito + estado terminal, idempotência e agregação.

Publica direto nas filas de tratamento (sem motor) para isolar o worker e valida:
  AC4  reconciliação: inbox == registros, resultado terminal para cada um
  AC5  idempotência: replay do mesmo lote não altera contagem, soma nem agregado
  AC16 contrato negativo: rejeições terminais, sem efeito colateral
  versão monotônica: revisão antiga não sobrescreve a nova

Uso (dentro da rede): python tests/integration/test_workers_e2e.py
"""
from __future__ import annotations

import json
import os
import time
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
TODAY = date.today().isoformat()
WINDOW = datetime.now(timezone.utc).replace(minute=0, second=0, microsecond=0).isoformat()


def rec(**kw) -> dict:
    base = {
        "event_id": str(uuid.uuid4()),
        "source_system": "poc",
        "source_id": kw.get("source_id", f"src-{uuid.uuid4().hex[:8]}"),
        "business_date": TODAY,
        "source_version": kw.get("source_version", 1),
        "amount": kw.get("amount", 10.0),
        "payload_pad": "x" * 120,
    }
    base.update(kw)
    return base


def publish(handler: str, lane: str, records: list[dict], tt_code: str, tt_ver: int) -> list[str]:
    url = SQS.get_queue_url(QueueName=f"treatment.{handler}.{lane}")["QueueUrl"]
    body = json.dumps({
        "envelope_id": str(uuid.uuid4()), "parent_envelope_id": str(uuid.uuid4()),
        "run_id": RUN_ID, "lane": lane, "handler": handler,
        "treatment_code": tt_code, "treatment_version": tt_ver,
        "accepted_at": int(time.time() * 1000), "records": records,
    })
    SQS.send_message(QueueUrl=url, MessageBody=body)
    return [r["event_id"] for r in records]


def wait_inbox(expected: int, timeout: float = 60) -> int:
    deadline = time.time() + timeout
    n = 0
    while time.time() < deadline:
        with psycopg2.connect(DSN) as c, c.cursor() as cur:
            cur.execute("SELECT count(*) FROM inbox WHERE run_id = %s", (RUN_ID,))
            n = cur.fetchone()[0]
        if n >= expected:
            return n
        time.sleep(0.5)
    return n


RUN_ID = str(uuid.uuid4())

# ---------- massa ----------
ok_map = [rec(record_type="position", account_id=f"acc-{i:03d}", quantity=1.0) for i in range(40)]
bad_map = [rec(record_type="position") for _ in range(5)]                       # sem account_id
ok_val = [rec(record_type="payment", amount=100.0 + i) for i in range(40)]
bad_val = [rec(record_type="payment", amount=-1.0) for _ in range(5)]           # amount negativo
ok_enr = [rec(record_type="customer", customer_id=f"cust-{i:05d}") for i in range(40)]
bad_enr = [rec(record_type="customer", customer_id="cust-99999") for _ in range(5)]  # não existe
agg = [rec(record_type="settlement_delta", account_id="acc-agg", asset_id="asset-1",
           amount=12.5, window_start=WINDOW) for _ in range(20)]
ent_id = "ent-shared-1"
dd_v1 = [rec(record_type="custody_position", source_id=ent_id, source_version=1, amount=100.0)]
dd_v2 = [rec(record_type="custody_position", source_id=ent_id, source_version=2, amount=250.0)]
dd_old = [rec(record_type="custody_position", source_id=ent_id, source_version=1, amount=999.0)]

plan = [
    ("map_layout", "batch", ok_map + bad_map, "map_layout", 1),
    ("validate_contract", "batch", ok_val + bad_val, "validate_contract", 1),
    ("enrich_lookup", "batch", ok_enr + bad_enr, "enrich_lookup", 1),
    ("aggregate_window", "batch", agg, "aggregate_window", 1),
    ("dedupe_upsert", "batch", dd_v1 + dd_v2 + dd_old, "dedupe_upsert", 1),
    ("map_layout", "online", [rec(record_type="position", account_id=f"acc-on-{i:02d}") for i in range(10)],
     "map_layout", 1),
]

with psycopg2.connect(DSN) as c, c.cursor() as cur:
    cur.execute("TRUNCATE inbox, treatment_result, record, aggregate_contribution, aggregate_result CASCADE")

# recria as filas de tratamento: purge não remove mensagem in-flight de rodada anterior,
# e isso contaminava a contagem. Recriar a fila descarta tudo.
def reset_queue(name: str) -> None:
    dlq_name = f"{name}.dlq"
    for n in (name, dlq_name):
        try:
            SQS.delete_queue(QueueUrl=SQS.get_queue_url(QueueName=n)["QueueUrl"])
        except Exception:
            pass
    dlq = SQS.create_queue(QueueName=dlq_name, Attributes={"MessageRetentionPeriod": str(4 * 24 * 3600)})
    dlq_arn = SQS.get_queue_attributes(QueueUrl=dlq["QueueUrl"], AttributeNames=["QueueArn"])["Attributes"]["QueueArn"]
    SQS.create_queue(QueueName=name, Attributes={
        "VisibilityTimeout": "60",
        "MessageRetentionPeriod": str(4 * 24 * 3600),
        "ReceiveMessageWaitTimeSeconds": "20",
        "RedrivePolicy": json.dumps({"deadLetterTargetArn": dlq_arn, "maxReceiveCount": "5"}),
    })

for handler, lane, *_ in plan:
    reset_queue(f"treatment.{handler}.{lane}")

total = 0
for handler, lane, records, code, ver in plan:
    publish(handler, lane, records, code, ver)
    total += len(records)

print(f"publicados {total} registros em {len(plan)} envelopes")
got = wait_inbox(total)
ok = True
if got == total:
    print(f"[PASS] inbox: {got}/{total} registros")
else:
    print(f"[FAIL] inbox: {got}/{total}")
    ok = False

time.sleep(2)  # deixa os últimos commits assentarem

with psycopg2.connect(DSN) as c, c.cursor() as cur:
    cur.execute("SELECT treatment_code, status, count(*) FROM treatment_result"
                " WHERE run_id = %s GROUP BY 1,2 ORDER BY 1,2", (RUN_ID,))
    rows = cur.fetchall()

print("\nresultado por tratamento:")
for code, status, n in rows:
    print(f"  {code:20} {status:10} {n}")

expect = {
    ("map_layout", "committed"): 50, ("map_layout", "rejected"): 5,
    ("validate_contract", "committed"): 40, ("validate_contract", "rejected"): 5,
    ("enrich_lookup", "committed"): 40, ("enrich_lookup", "rejected"): 5,
    ("aggregate_window", "committed"): 20,
    ("dedupe_upsert", "committed"): 3,
}
actual = {(code, status): n for code, status, n in rows}
for k, want in expect.items():
    if actual.get(k) != want:
        print(f"[FAIL] {k}: esperado {want}, obtido {actual.get(k)}")
        ok = False
print("[PASS] contagens por status conferem" if ok else "[FAIL] contagens divergem")

with psycopg2.connect(DSN) as c, c.cursor() as cur:
    cur.execute("SELECT count(*) FROM record WHERE run_id = %s", (RUN_ID,))
    records_n = cur.fetchone()[0]
    cur.execute("SELECT total, events FROM aggregate_result WHERE agg_key = 'acc-agg|asset-1'")
    agg_row = cur.fetchone()
    cur.execute("SELECT amount, source_version FROM record WHERE source_id = %s AND business_date = %s",
                (ent_id, TODAY))
    dedupe_row = cur.fetchone()

print(f"\nrecord rows={records_n} (esperado 151 = 50 map + 40 val + 40 enr + 20 agg + 1 entidade)")
if records_n != 151:
    print("[FAIL] contagem de record")
    ok = False
else:
    print("[PASS] record gravado só para committed (151)")

if agg_row is None or float(agg_row[0]) != 250.0 or agg_row[1] != 20:
    print(f"[FAIL] agregado: {agg_row} (esperado total=250, events=20)")
    ok = False
else:
    print(f"[PASS] agregado total={agg_row[0]} events={agg_row[1]}")

if dedupe_row is None or float(dedupe_row[0]) != 250.0 or int(dedupe_row[1]) != 2:
    print(f"[FAIL] versão monotônica: {dedupe_row} (esperado amount=250, version=2)")
    ok = False
else:
    print(f"[PASS] upsert manteve a revisão nova: amount={dedupe_row[0]} version={dedupe_row[1]}")

# ---------- idempotência: replay de tudo ----------
for handler, lane, records, code, ver in plan:
    publish(handler, lane, records, code, ver)
time.sleep(6)

with psycopg2.connect(DSN) as c, c.cursor() as cur:
    cur.execute("SELECT count(*) FROM inbox WHERE run_id = %s", (RUN_ID,))
    inbox2 = cur.fetchone()[0]
    cur.execute("SELECT count(*) FROM record WHERE run_id = %s", (RUN_ID,))
    records2 = cur.fetchone()[0]
    cur.execute("SELECT total, events FROM aggregate_result WHERE agg_key = 'acc-agg|asset-1'")
    agg2 = cur.fetchone()

if inbox2 == total and records2 == records_n and agg2 and float(agg2[0]) == 250.0:
    print(f"[PASS] replay idempotente: inbox={inbox2}, record={records2}, agregado={agg2[0]}")
else:
    print(f"[FAIL] replay alterou estado: inbox={inbox2}, record={records2}, agregado={agg2}")
    ok = False

print("\nF3 OK" if ok else "\nF3 FALHOU")
raise SystemExit(0 if ok else 1)
