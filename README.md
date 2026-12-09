# motor-tratamentos

POC de um **motor único de classificação** para processamentos batch e online, com catálogo
versionado, execução desacoplada por handler × lane e medição de capacidade — tudo em Docker
(Postgres 16 + Ministack SQS/S3), sem conta AWS.

- **Status:** F0 e F1 concluídos (gate de escrita PASS); F2 com motor rodando e provado em teste;
  F3→F5 pendentes.
- **Plano normativo:** [`docs/plano-v9.md`](docs/plano-v9.md)
- **Metodologia de medição:** [`docs/metodologia.md`](docs/metodologia.md)
- **Resultados (ACs):** [`docs/resultados.md`](docs/resultados.md)

## Estado atual

| Fase | Estado | Evidência |
|---|---|---|
| F0 — compose, emulador, filas, orçamento | **PASS** (12/12 checks) | `docs/evidencias/f0/` |
| F1 — gate de escrita | **PASS** — `copy_merge` 3.728 rows/s vs 750/s nominais | `docs/evidencias/f1/` |
| F2 — motor único (classificação, outbox, relay) | **PASS** — 1.000/1.000 decisões, paridade entre lanes | `docs/evidencias/f2/` |
| F3 — workers, inbox, idempotência | **PASS** — 168/168, replay idempotente, agregado conferido | `docs/evidencias/f3/` |
| F4 — prioridade e topologias | **PASS** — S5, T3 e S9 (T1 não executado: parar containers exige consentimento) | `docs/evidencias/f5/` |
| F5 — carga plena e relatório | **PASS** — S0/S1/S3/S3D + `docs/relatorio-final.md` | `docs/evidencias/f4/` |

Detalhe de cada critério de aceite em [`docs/resultados.md`](docs/resultados.md).
Decisões e procedimento como issue: [ADR-001](https://github.com/ortizgui/motor-tratamentos/issues/1) ·
[ADR-002](https://github.com/ortizgui/motor-tratamentos/issues/2) ·
[ADR-003](https://github.com/ortizgui/motor-tratamentos/issues/3) ·
[runbook](https://github.com/ortizgui/motor-tratamentos/issues/4).
Como rodar neste ambiente: [`docs/runbook-local.md`](docs/runbook-local.md).

## Baseline (v9)

| Cenário | Batch | Online | Objetivo |
|---|---|---|---|
| Smoke (S0) | 9.700 | 300 | oráculo e métricas |
| Principal (S3) | 97.000 em t0 | 3.000 em 100 s (30/s) | concorrência real, 97/3 |
| Confirmação (S4) | 291.000 em t0 | 9.000 em 300 s | proporcional |

Vazão alvo: **700/s piso técnico, 750/s nominal, 1.000/s desejável** (somando lanes, eventos únicos).
A janela de 4h para 10M batch exige 694,45 batch/s e **715,93 eventos/s** com o mix 97/3 simultâneo.

## Estrutura

```
docker-compose.yml        # infra: postgres, ministack, prometheus/cadvisor (profile obs)
docker-compose.app.yml    # api, motor, 5 workers (F0 constrói)
sql/                      # 001_schema, 002_seed_catalog, 003_partitions
config/treatments/        # catálogo versionado (5 tratamentos)
scripts/                  # setup_queues, capacity_math, generate_batch, load_online,
                          # autoscaler, run_scenario, collect, report
src/{Api,Motor,Workers,Loader,Shared}
tests/{unit,integration,contract,faults}
docs/{plano-v9,metodologia,resultados,sizing-aws,evidencias}
```

## Quickstart

```bash
cp .env.example .env
make up && make db-init && make queues   # infra + schema + 22 filas
docker compose -f docker-compose.yml -f docker-compose.app.yml up -d motor
```

Passo a passo, armadilhas do host e comandos de teste: [`docs/runbook-local.md`](docs/runbook-local.md).

## Regras que não se negociam neste repo

- **Um serviço Motor, uma implementação de `Classify`** para as duas lanes. Lane é metadado
  operacional; `allowed_lanes` é elegibilidade, nunca uma segunda regra.
- **Fila segue handler × lane**; tratamento é configuração versionada. Não se cria serviço por
  configuração.
- **Decisão + outbox no mesmo commit**; **inbox + efeito + estado terminal na mesma transação**;
  confirmação no SQS só depois do commit.
- **Idempotência por `event_id`**; identidade de entidade é `(source_system, source_id, business_date)`.
- Toda conclusão do relatório é etiquetada: `medição local`, `hipótese` ou `extrapolação AWS`.
