# Volumetria — o que o sistema consome por evento e por dia

Medição local (Docker/Postgres 16/ministack), 3 rodadas S3D com online 1:1.
Nada aqui é extrapolação de AWS: são deltas medidos em `pg_stat_wal` e tamanho de relação.
Produção assumida: **10.000.000 batch + 300.000 online por dia = 10,3M eventos/dia** (plano v9 §6).

## Por rodada (203.000 eventos: 200k batch + 3k online)

| Rodada | lote drenado | lote rec/s | WAL da rodada | WAL/evento | p95 online sob saturação |
|---|---:|---:|---:|---:|---:|
| r1 | 33,5 s | 5.972 | 750,5 MB | 3,61 KB | 971 ms |
| r2 | 37,0 s | 5.407 | 937,5 MB | 4,51 KB | 789 ms |
| r3 | 45,0 s | 4.440 | 901,5 MB | 4,34 KB | 1.025 ms |
| **mediana** | — | — | — | **4,34 KB** | **971 ms** |

WAL total das 3 rodadas: **2,41 GiB para 609.000 eventos**.

## Por evento (medido, com índices)

- **WAL: 4,34 KB/evento** no mix completo (faixa 3,61–4,51) e **2,09 KB/evento** em carga só de
  `map_layout` — o custo depende do handler. O gate F1 mediu 2,4 KB em escrita isolada e subestimou
  o caminho completo. **Update não reduz WAL**: 1,97 KB/evento com 80% de updates contra 2,09 KB
  com 100% de inserts (mesma carga de 20k eventos).
- **Depois do tuning de upsert** (PK redundante removida, `fillfactor=80`, worker batch acumulando
  1.000 registros por transação): **3,03 KB/evento (mediana de 3 rodadas; 2,80–3,19)**, **−30%**.
  HOT subiu de 3,4% para 20,8%. Vazão do lote não piorou (5.532 rec/s de mediana). p95 do online
  sob saturação não mudou (955 ms) — o WAL total não era o único fator da cauda.
  Evidência: `evidencias/f5/wal_tuned_rounds.json`.
- **Dados persistidos** — separar o que é por evento do que é por entidade:

  | O que | Bytes/evento | Cresce com update? |
  |---|---:|---|
  | `inbox` | 123 | **sim** (um event_id por evento) |
  | `decision` | 160 | **sim** |
  | `treatment_result` | 160 | **sim** |
  | `outbox` (por envelope) | 118 | **sim** |
  | agregados | 40 | sim (só eventos de `aggregate_window`) |
  | **subtotal append-only** | **~567** | **sempre cresce** |
  | `record` (entidade) | 734–817 | **não** (upsert por `source_system, source_id, business_date`) |

## Projeção diária e mensal (10,3M eventos/dia)

- **WAL: 45,7 GB/dia** no mix completo (1,37 TB/mês) e **32,0 GB/dia** após o tuning de upsert
  (3,03 KB/evento). Faixa por handler: 2,0–4,3 KB/evento.
- **Storage: 5,8 GB/dia só das tabelas append-only** (não tem upsert que salve: cada evento é
  uma decisão auditável) **+ 0,73 GB por milhão de entidades novas por dia**.
  - 100% de entidades novas: ~13,4 GB/dia (o cenário medido)
  - 20% novas (80% atualização): ~7,3 GB/dia
  - 5% novas: ~6,2 GB/dia
- **Blast radius do update**: atualização gera dead tuple. No teste 5x (20k eventos / 4k chaves),
  13.219 dead tuples e o disco subiu praticamente o mesmo do insert (13,7 vs 14,7 MB) até o vacuum.
  Espaço volta, mas o high-water mark e o bloat ficam — autovacuum tem que acompanhar.
- **SQS: 350.000 mensagens/dia** (50k batch + 300k online)
- **Commits: ≥350.000/dia** (um por envelope batch, um por evento online)
- **Requisições SQS faturáveis** (send + receive + delete, ~2 por mensagem + long-poll vazio): ~21–23M/mês ≈ **US$ 8–10/mês** a US$ 0,40/M

### Steady state com retenção

As tabelas append-only são o que cresce para sempre. Com **retenção de 7 dias** em
`inbox/decision/treatment_result/outbox`: ~40 GB em regime + a tabela `record`
(que cresce por entidade, não por evento) + agregados. Sem retenção: ~400 GB/mês no pior caso
(100% de entidades novas) e ~220 GB/mês com 80% de updates.

## O que isso implica

1. **Retenção não é opcional.** 439 GB/mês de tabelas do pipeline; `record` sozinho é 57%
   do volume. Sem política de retenção por `business_date`, o RDS existente cresce mais que
   a carga atual em poucos meses.
2. **WAL de 45 GB/dia** é o número que explica o gargalo do SLA: é o mesmo recurso que o batch
   satura. Qualquer estimativa de custo/IOPS de RDS tem que partir dele, não dos 24 GB/dia
   estimados antes (base 2,4 KB).
3. **Custo de SQS é irrelevante** (≈US$ 10/mês); a decisão de 1:1 no online não tem impacto
   financeiro, só de latência e isolamento.
4. **Batch: 1 mensagem por 200 eventos** continua correto — 50k mensagens/dia e 1 commit por
   envelope é o que amortiza o custo de fsync. Online não: 300k mensagens/dia é barato e
   compra isolamento por evento.

## Limites desta medição

- Emulador local (ministack): latência de entrega SQS não é transferível para AWS.
- WAL inclui o `TRUNCATE` de reset entre rodadas (ordem de poucos MB, não altera a mediana).
- Sem baseline de produção: o delta de storage/WAL sobre o RDS existente não foi medido.
