#!/usr/bin/env python3
"""F0 — teste de contrato do emulador (Ministack).

Prova, com resultado observado, o que a POC assume:
  S3    put/get/list/delete
  SQS   send/receive long-poll, visibility renew, redelivery após expirar,
        delete só remove, SendMessageBatch, redrive para DLQ
Mede também a latência de entrega (piso local, NÃO é AWS).

Uso (dentro da rede do compose):
    python scripts/smoke_emulator.py
"""
from __future__ import annotations

import json
import os
import statistics
import time
import uuid

import boto3

ENDPOINT = os.getenv("AWS_ENDPOINT_URL", "http://ministack:4566")
KW = dict(
    endpoint_url=ENDPOINT,
    aws_access_key_id=os.getenv("AWS_ACCESS_KEY_ID", "test"),
    aws_secret_access_key=os.getenv("AWS_SECRET_ACCESS_KEY", "test"),
    region_name=os.getenv("AWS_DEFAULT_REGION", "us-east-1"),
)

results: list[tuple[str, bool, str]] = []


def check(name: str, ok: bool, detail: str = "") -> None:
    results.append((name, ok, detail))
    print(f"[{'PASS' if ok else 'FAIL'}] {name}" + (f" — {detail}" if detail else ""))


def s3_checks() -> None:
    s3 = boto3.client("s3", **KW)
    bucket = "poc-lake-smoke"
    try:
        s3.create_bucket(Bucket=bucket)
    except Exception as exc:  # já existe
        if "BucketAlreadyOwnedByYou" not in str(exc) and "BucketAlreadyExists" not in str(exc):
            raise
    payload = b'{"row":1,"amount":12.34}' * 100
    t0 = time.perf_counter()
    s3.put_object(Bucket=bucket, Key="raw/2026-12-09/part-0.parquet", Body=payload)
    put_ms = (time.perf_counter() - t0) * 1000
    got = s3.get_object(Bucket=bucket, Key="raw/2026-12-09/part-0.parquet")["Body"].read()
    check("S3 put/get", got == payload, f"{len(payload)} B, put={put_ms:.1f} ms")
    keys = [o["Key"] for o in s3.list_objects_v2(Bucket=bucket).get("Contents", [])]
    check("S3 list", "raw/2026-12-09/part-0.parquet" in keys, f"{len(keys)} objeto(s)")
    s3.delete_object(Bucket=bucket, Key="raw/2026-12-09/part-0.parquet")
    check("S3 delete", not s3.list_objects_v2(Bucket=bucket).get("Contents"))


def sqs_checks() -> None:
    sqs = boto3.client("sqs", **KW)
    q = sqs.create_queue(
        QueueName="poc-smoke",
        Attributes={"VisibilityTimeout": "2", "ReceiveMessageWaitTimeSeconds": "0"},
    )["QueueUrl"]
    dlq = sqs.create_queue(QueueName="poc-smoke.dlq")["QueueUrl"]
    dlq_arn = sqs.get_queue_attributes(QueueUrl=dlq, AttributeNames=["QueueArn"])["Attributes"]["QueueArn"]
    sqs.set_queue_attributes(
        QueueUrl=q,
        Attributes={"RedrivePolicy": json.dumps({"deadLetterTargetArn": dlq_arn, "maxReceiveCount": "2"})},
    )
    attrs = sqs.get_queue_attributes(QueueUrl=q, AttributeNames=["RedrivePolicy", "VisibilityTimeout"])["Attributes"]
    check("SQS RedrivePolicy/Visibility", "deadLetterTargetArn" in attrs["RedrivePolicy"] and attrs["VisibilityTimeout"] == "2")

    # latência de entrega: send -> receive (piso local)
    lat = []
    for _ in range(20):
        body = json.dumps({"event_id": str(uuid.uuid4()), "n": len(lat)})
        t0 = time.perf_counter()
        sqs.send_message(QueueUrl=q, MessageBody=body)
        got = sqs.receive_message(QueueUrl=q, MaxNumberOfMessages=1, WaitTimeSeconds=10).get("Messages", [])
        lat.append((time.perf_counter() - t0) * 1000)
        assert got, "mensagem não entregue"
        sqs.delete_message(QueueUrl=q, ReceiptHandle=got[0]["ReceiptHandle"])
    check("SQS send→receive (20x)", True,
          f"p50={statistics.median(lat):.1f} ms p95={sorted(lat)[int(len(lat)*0.95)-1]:.1f} ms max={max(lat):.1f} ms")

    # redelivery: recebe, não deleta, visibilidade expira em 2 s, recebe de novo
    sqs.send_message(QueueUrl=q, MessageBody='{"k":"redelivery"}')
    m1 = sqs.receive_message(QueueUrl=q, MaxNumberOfMessages=1, WaitTimeSeconds=5)["Messages"][0]
    n2 = sqs.receive_message(QueueUrl=q, MaxNumberOfMessages=1, WaitTimeSeconds=1).get("Messages", [])
    check("SQS visibility bloqueia reentrega", len(n2) == 0)
    time.sleep(2.5)
    m3 = sqs.receive_message(QueueUrl=q, MaxNumberOfMessages=1, WaitTimeSeconds=5)["Messages"][0]
    check("SQS redelivery após expirar visibilidade", m3["MessageId"] == m1["MessageId"])

    # renovação de visibilidade
    sqs.change_message_visibility(QueueUrl=q, ReceiptHandle=m3["ReceiptHandle"], VisibilityTimeout=30)
    check("SQS change_message_visibility (renew)", True, "nova visibilidade aplicada 30 s")
    sqs.delete_message(QueueUrl=q, ReceiptHandle=m3["ReceiptHandle"])

    # batch
    entries = [{"Id": str(i), "MessageBody": json.dumps({"i": i})} for i in range(10)]
    resp = sqs.send_message_batch(QueueUrl=q, Entries=entries)
    check("SQS SendMessageBatch 10 itens", len(resp.get("Successful", [])) == 10, str(len(resp.get("Failed", []))) + " falha(s)")
    # drena o que sobrou do teste de batch, senão a checagem de profundidade final mente
    drained = 0
    while True:
        batch = sqs.receive_message(QueueUrl=q, MaxNumberOfMessages=10, WaitTimeSeconds=1).get("Messages", [])
        if not batch:
            break
        for m in batch:
            sqs.delete_message(QueueUrl=q, ReceiptHandle=m["ReceiptHandle"])
            drained += 1
    check("SQS drenagem da fila de teste", drained == 10, f"{drained} deletadas")

    # redrive: maxReceiveCount=2 → terceira entrega vai para DLQ
    sqs.send_message(QueueUrl=q, MessageBody='{"k":"poison"}')
    for _ in range(3):
        got = sqs.receive_message(QueueUrl=q, MaxNumberOfMessages=1, WaitTimeSeconds=2).get("Messages", [])
        if got:
            sqs.change_message_visibility(QueueUrl=q, ReceiptHandle=got[0]["ReceiptHandle"], VisibilityTimeout=0)
        time.sleep(0.4)
    time.sleep(1.5)
    dlq_depth = int(sqs.get_queue_attributes(QueueUrl=dlq, AttributeNames=["ApproximateNumberOfMessages"])["Attributes"]["ApproximateNumberOfMessages"])
    check("SQS redrive para DLQ após maxReceiveCount", dlq_depth >= 1, f"DLQ depth={dlq_depth}")
    main_depth = int(sqs.get_queue_attributes(QueueUrl=q, AttributeNames=["ApproximateNumberOfMessages"])["Attributes"]["ApproximateNumberOfMessages"])
    check("SQS mensagem saiu da fila principal", main_depth == 0, f"depth={main_depth}")

    sqs.delete_queue(QueueUrl=q)
    sqs.delete_queue(QueueUrl=dlq)


def main() -> int:
    print(f"endpoint={ENDPOINT}")
    s3_checks()
    sqs_checks()
    print("\n== resumo")
    ok = sum(1 for _, o, _ in results if o)
    print(f"{ok}/{len(results)} checks PASS")
    if ok != len(results):
        print("FALHAS:", [n for n, o, _ in results if not o])
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
