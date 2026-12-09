# Resultados por AC

Estado inicial: **NOT RUN** — nada executado ainda.

| AC | Critério resumido | Status | Evidência |
|---|---|---|---|
| AC1 | roteamento completo, zero discrepância | **PASS (F2)** 1.000/1.000 | `evidencias/f2/motor_e2e.log` |
| AC2 | online p95 ≤ 300 ms / p99 ≤ 1 s por janela de 30 s | NOT RUN | — |
| AC3 | S3/S4 concluem; backlog zero; tempo total | NOT RUN | — |
| AC4 | reconciliação por ID, sem pendência | **PASS parcial (F3)** inbox 168/168, sem pendência | `evidencias/f3/workers_e2e.log` |
| AC5 | idempotência vs oráculo (hash canônico) | **PASS (F3)** replay não altera contagem, soma nem agregado | `evidencias/f3/workers_e2e.log` |
| AC6 | CPU/mem/conexões/locks/WAL | NOT RUN | — |
| AC7 | snapshot ≤ 5 s, versão preservada, rollback | NOT RUN | — |
| AC8 | 3 rodadas, mediana, amplitude | **PASS no gate F1** (3 por tamanho) | `evidencias/f1/bench_write.csv` |
| AC9 | batch ≥ 210/s sob concorrência | NOT RUN | — |
| AC10 | falha isolada não para os outros | NOT RUN | — |
| AC11 | T1/T2/T3 com orçamento equivalente | NOT RUN | — |
| AC12 | autoscaler converge, sem flapping | NOT RUN | — |
| AC13 | toda conclusão etiquetada | NOT RUN | — |
| AC14 | seis tempos com quantis | NOT RUN | — |
| AC15 | série por minuto sem buracos | NOT RUN | — |
| AC16 | redrive sem efeito duplicado | **PASS parcial (F3)** rejeição terminal + replay idempotente | `evidencias/f3/workers_e2e.log` |
| AC17 | gates antes de carga plena | **PASS (F0+F1)** | `evidencias/f0/report.md`, `evidencias/f1/report.md` |
| AC18 | motor único, paridade de regra entre lanes | **PASS (F2)** 7/7 tipos + contrato negativo | `evidencias/f2/lane_parity.log` |
| AC19 | goodput por lane/handler/estágio | NOT RUN | — |
| AC20 | 750/s nominais + SLA online | NOT RUN | — |
| AC21 | custo incremental AWS (RDS excluído) | NOT RUN | — |

Regra: nenhum AC é marcado PASS sem o artefato de evidência correspondente na pasta da rodada.
