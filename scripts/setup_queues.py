#!/usr/bin/env python3
"""Cria as filas da POC no emulador (Ministack) a partir do catálogo.

22 filas: 2 de ingestão + 9 de tratamento + 11 DLQs (uma por fila).

Uso:
    AWS_ENDPOINT_URL=http://localhost:4566 python scripts/setup_queues.py [--drop]
"""
from __future__ import annotations

import argparse
import json
import os
import pathlib
import sys

import boto3

ROOT = pathlib.Path(__file__).resolve().parent.parent
TREATMENTS_DIR = ROOT / "config" / "treatments"

VISIBILITY_TIMEOUT = int(os.getenv("VISIBILITY_TIMEOUT_S", "300"))
MAX_RECEIVE = 5
RETENTION = 4 * 24 * 3600


def load_treatments() -> list[dict]:
    out = []
    for path in sorted(TREATMENTS_DIR.glob("*.json")):
        out.append(json.loads(path.read_text(encoding="utf-8")))
    if not out:
        sys.exit(f"nenhum tratamento em {TREATMENTS_DIR}")
    return out


def desired_queues(treatments: list[dict]) -> list[str]:
    queues = ["ingest.online", "ingest.batch"]
    for t in treatments:
        handler = t["handler"]
        for lane in t["allowed_lanes"]:
            queues.append(f"treatment.{handler}.{lane}")
    return queues


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--drop", action="store_true", help="apaga as filas antes de recriar")
    args = ap.parse_args()

    endpoint = os.getenv("AWS_ENDPOINT_URL", "http://localhost:4566")
    sqs = boto3.client(
        "sqs",
        endpoint_url=endpoint,
        aws_access_key_id=os.getenv("AWS_ACCESS_KEY_ID", "test"),
        aws_secret_access_key=os.getenv("AWS_SECRET_ACCESS_KEY", "test"),
        region_name=os.getenv("AWS_DEFAULT_REGION", "us-east-1"),
    )

    queues = desired_queues(load_treatments())
    print(f"{len(queues)} filas de trabalho + {len(queues)} DLQs = {len(queues) * 2}")

    created = 0
    for name in queues:
        dlq_name = f"{name}.dlq"
        if args.drop:
            for n in (name, dlq_name):
                try:
                    url = sqs.get_queue_url(QueueName=n)["QueueUrl"]
                    sqs.delete_queue(QueueUrl=url)
                except sqs.exceptions.QueueDoesNotExist:
                    pass

        dlq = sqs.create_queue(QueueName=dlq_name, Attributes={"MessageRetentionPeriod": str(RETENTION)})
        dlq_arn = sqs.get_queue_attributes(QueueUrl=dlq["QueueUrl"], AttributeNames=["QueueArn"])["Attributes"]["QueueArn"]

        attrs = {
            "VisibilityTimeout": str(VISIBILITY_TIMEOUT),
            "MessageRetentionPeriod": str(RETENTION),
            "ReceiveMessageWaitTimeSeconds": "20",
            "RedrivePolicy": json.dumps({"deadLetterTargetArn": dlq_arn, "maxReceiveCount": str(MAX_RECEIVE)}),
        }
        sqs.create_queue(QueueName=name, Attributes=attrs)
        created += 2

    print(f"ok: {created} filas no ar em {endpoint}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
