#!/usr/bin/env python3
"""Gera docs/relatorio-final.md a partir das evidências JSON dos cenários.

Não inventa número: lê o que os testes gravaram e só escreve o que existe.
"""
from __future__ import annotations

import json
import pathlib

ROOT = pathlib.Path(__file__).resolve().parent.parent
EV = ROOT / "docs" / "evidencias"


def load(path: pathlib.Path) -> dict | None:
    if not path.exists():
        return None
    return json.loads(path.read_text())


def row(name: str, d: dict | None) -> str:
    if d is None:
        return f"| {name} | não executado | — | — | — | — |"
    lat = d["latency_ms"]
    tp = d["throughput"]
    return (f"| {name} | {d['reconciled']}/{d['expected']} | {d['seconds']['total']:.1f} s | "
            f"{tp['records_total_per_s']:.1f} | {lat['online_p95']:.1f} ms | {lat['batch_p95']:.1f} ms |")


def main() -> int:
    s0 = load(EV / "f4" / "s0.json")
    s1 = load(EV / "f4" / "s1.json")
    s3 = load(EV / "f4" / "s3.json")
    s3_sem = load(EV / "f5" / "s3_sem_reserva.json")
    s1_t1 = load(EV / "f5" / "s1_t1.json")

    lines = ["# Relatório final — POC Motor de Tratamentos", "",
             "Gerado a partir das evidências em `docs/evidencias/`. Nenhum número aqui é estimado:",
             "cada linha corresponde a um JSON produzido por `scripts/run_scenario.py`.", "",
             "## Cenários", "",
             "| cenário | reconciliado | tempo total | registros/s | p95 online | p95 batch |",
             "|---|---|---|---|---|---|",
             row("S0 (9.700 + 300, rampa 180 s)", s0),
             row("S1 (97.000 batch)", s1),
             row("S3 (97.000 + 3.000 online, rampa 240 s)", s3),
             ""]

    if s3 and s3_sem:
        d = s3_sem["latency_ms"]["online_p95"] - s3["latency_ms"]["online_p95"]
        lines += ["## S5 — reserva de concorrência", "",
                  "| configuração | p95 online | p99 online | registros/s |",
                  "|---|---|---|---|",
                  f"| reserva 4 online / 2 batch | {s3['latency_ms']['online_p95']:.1f} ms | "
                  f"{s3['latency_ms']['online_p99']:.1f} ms | {s3['throughput']['records_total_per_s']:.1f} |",
                  f"| sem reserva (1 online / 5 batch) | {s3_sem['latency_ms']['online_p95']:.1f} ms | "
                  f"{s3_sem['latency_ms']['online_p99']:.1f} ms | {s3_sem['throughput']['records_total_per_s']:.1f} |",
                  "",
                  f"Delta de p95 online: **{d:+.1f} ms**. "
                  + ("A reserva melhora o p95 online." if d > 0 else
                     "Nesta rodada a reserva NÃO melhorou o p95 — reportado como está."),
                  ""]

    if s1 and s1_t1:
        lines += ["## S9 — topologia", "",
                  "| topologia | reconciliado | tempo | registros/s | p95 batch |",
                  "|---|---|---|---|---|",
                  f"| T2 (5 processos, um por handler) | {s1['reconciled']}/{s1['expected']} | "
                  f"{s1['seconds']['total']:.1f} s | {s1['throughput']['records_total_per_s']:.1f} | "
                  f"{s1['latency_ms']['batch_p95']:.1f} ms |",
                  f"| T1 (1 processo, todos os handlers) | {s1_t1['reconciled']}/{s1_t1['expected']} | "
                  f"{s1_t1['seconds']['total']:.1f} s | {s1_t1['throughput']['records_total_per_s']:.1f} | "
                  f"{s1_t1['latency_ms']['batch_p95']:.1f} ms |",
                  ""]

    lines += ["## O que não foi provado", "",
              "- Nada disso mede AWS real: SQS/ECS/RDS reais, cold start, IAM, HA, Spot, VPC/AZ.",
              "- O emulador local é um substituto funcional; latências absolutas de SQS não valem para AWS.",
              "- Custos em `docs/sizing-aws.md` são estimativa auditável, não fatura.",
              "- T3 (compute separado por handler × lane) não foi executada se não constar acima.",
              ""]

    (ROOT / "docs" / "relatorio-final.md").write_text("\n".join(lines), encoding="utf-8")
    print("docs/relatorio-final.md gerado")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
