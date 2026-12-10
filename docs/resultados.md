# Resultados por AC

Regra: nenhum AC é marcado PASS sem o artefato de evidência correspondente versionado.
`PASS` = cumprido e medido · `FAIL` = medido e não cumprido · `PARCIAL` = parte medida · `NOT RUN` = não executado.

| AC | Critério resumido | Status | Evidência |
|---|---|---|---|
| AC1 | roteamento completo, zero discrepância | **PASS** — 1.000/1.000 no motor; 168/168 nos workers; 203.000/203.000 em S3D | `evidencias/f2/motor_e2e.log`, `evidencias/f3/workers_e2e.log`, `evidencias/f4/s3d.json` |
| AC2 | online p95 ≤ 300 ms e p99 ≤ 1 s por janela | **FAIL no e2e / substituído em 2026-12-10 pelo critério de aceite** — e2e: p95 955 ms (909–989, 3 rodadas tunadas), p99 1.106; **aceite: p95 8–11 ms sob saturação** (PASS). Detalhe na seção "Revisão de contrato" | `evidencias/f5/tuned_r*/`, `evidencias/f5/s2.json`, `relatorio-final.md` §3 |
| AC3 | S3/S4 concluem, backlog zero, tempo total | **PASS** — S1 97.000 em 14,3 s; S3 100.000; S3D 203.000, zero pendência, `outbox_pending=0` | `evidencias/f4/*.json` |
| AC4 | reconciliação por ID, sem pendência | **PASS** — `treatment_result` bate 100% com o publicado em todos os cenários | `evidencias/f4/*.json`, `f3/workers_e2e.log` |
| AC5 | idempotência vs oráculo | **PASS** — replay do lote inteiro não altera contagem, soma nem agregado | `evidencias/f3/workers_e2e.log` |
| AC6 | CPU/mem/conexões/locks/WAL | **PARCIAL** — memória por serviço (53 MiB/worker), **WAL 4,34 KB/evento (mediana) → 3,03 depois do tuning (−30%)**, storage ~1,42–1,50 KB/evento; esperas de lock amostradas 1/s. Detalhe em `volumetria.md` | `evidencias/f3/docker_stats.txt`, `f1/report.md`, `f5/db_s3d.json`, `f5/wal_tuned_rounds.json`, `docs/volumetria.md` |
| AC7 | snapshot de catálogo ≤ 5 s, versão preservada, rollback | **PASS** — 3 snapshots (v3/v4/v5) no meio da carga: troca observada em 1,09 s, rollback em 1,03 s sem rebuild; 1.200 decisões, 1.200 resultados, zero efeito duplicado. Rodada 1 reprovou e revelou `config_version` hardcoded em `1` (corrigido) | `evidencias/f5/ac7.json` |
| AC8 | 3 rodadas, mediana e amplitude | **PASS** — gate F1 com 3 rodadas por tamanho; T2 em S3D com 4 rodadas | `evidencias/f1/bench_write.csv`, `relatorio-final.md` §3 |
| AC9 | batch ≥ 210 registros/s sob concorrência | **PASS** — lote sustentou 3.397–6.774 rec/s com online ativo (piso exigido 210) | `evidencias/f4/s3*.json` |
| AC10 | falha isolada não para os outros handlers | **PARCIAL** — worker de `aggregate_window` morreu no start e os outros 4 seguiram processando; não houve teste de falha em execução | `evidencias/f3/report.md` |
| AC11 | T1/T2/T3 com orçamento equivalente | **PARCIAL** — T2 (4 rodadas) e T3 (1 rodada) medidos; **T1 não executado** | `evidencias/f5/s3d_t3.json`, `relatorio-final.md` §3 |
| AC12 | autoscaler converge, sem flapping | **NOT RUN** — autoscaler não implementado (decisão de escopo, documentada) | — |
| AC13 | toda conclusão etiquetada (medido vs estimado) | **PASS** — `relatorio-final.md` §6 e `sizing-aws.md` separam medição de estimativa | `docs/relatorio-final.md` |
| AC14 | seis tempos com quantis | **PARCIAL** — total, admissão (motor→decision), estágio worker e publicação da API; faltam os outros dois | `evidencias/f5/db_s3d.json`, `f4/*.json` |
| AC15 | série por minuto sem buracos | **NOT RUN** — sem coleta prometheus no cenário (só amostragem pontual) | — |
| AC16 | redrive sem efeito duplicado | **PASS** — rejeição terminal + replay idempotente; DLQ configurada com `maxReceiveCount=5` | `evidencias/f3/workers_e2e.log`, `f0/smoke_emulator.log` |
| AC17 | gates antes de carga plena | **PASS** — F0 (12/12 contrato) e F1 (3.728 rec/s vs 750 nominais) | `evidencias/f0/report.md`, `f1/report.md` |
| AC18 | motor único, paridade de regra entre lanes | **PASS** — 7/7 tipos idênticos nas duas lanes + contrato negativo (`settlement_delta` unrouted) | `evidencias/f2/lane_parity.log` |
| AC19 | goodput por lane/handler/estágio | **PARCIAL** — goodput por lane e por handler em todos os cenários; por estágio só admissão/worker | `evidencias/f4/*.json` (`by_treatment`) |
| AC20 | 750/s nominais + SLA online | **FAIL no texto original / reavaliado em 2026-12-10** — vazão supera o nominal com folga (5.532–6.774 rec/s); o e2e de 300 ms não se sustenta sob saturação (955 ms), mas o **aceite** passa (8–11 ms). Ver "Revisão de contrato" | `relatorio-final.md` §1–§3, `evidencias/f5/tuned_r*/` |
| AC21 | custo incremental AWS (RDS excluído) | **NOT RUN** — `sizing-aws.md` tem premissas e fórmula, sem número fechado | `docs/sizing-aws.md` |

## Placar

- **PASS**: AC1, AC3, AC4, AC5, AC7, AC8, AC9, AC13, AC16, AC17, AC18 — 11
- **FAIL perante o texto do plano v9**: AC2, AC20 (o mesmo achado: e2e do online sob saturação) — 2
- **PARCIAL**: AC6, AC10, AC11, AC14, AC19 — 5
- **NOT RUN**: AC12, AC15, AC21 — 3

O FAIL de AC2/AC20 é o achado mais importante da POC: a arquitetura entrega vazão com folga e
idempotência comprovada, mas **não entrega o e2e de 300 ms quando o batch satura o banco** — o p95
fica em 955 ms e a causa medida é WAL/contenção de escrita (`relatorio-final.md` §4), não a
admissão do motor.

## Revisão de contrato (2026-12-10)

O critério de 300 ms do plano v9 era **e2e** (chegada → commit). Medido: 955 ms de p95 sob
saturação. A decisão foi mudar o contrato, não o número:

- A API é **assíncrona**: `202` só depois da publicação durável, processamento desacoplado, conexão
  não fica presa.
- A notificação ao chamador vai por **evento no Kafka**, no desenho da solução — a POC para no
  Postgres e não implementa essa perna.
- Com isso, AC2/AC20 passam a ser avaliados contra o **aceite**: p95 **8–11 ms** sob saturação do
  lote (S3D tunado) e 3–4 ms com o sistema livre. O e2e continua medido e reportado como latência
  de conclusão (203 ms livre / 955 ms saturado), com alvo próprio a definir — 2 s é um ponto de
  partida.

Isto é mudança de contrato, registrada aqui e no README; a medição de 955 ms não foi apagada nem
reinterpretada como sucesso do critério antigo.
