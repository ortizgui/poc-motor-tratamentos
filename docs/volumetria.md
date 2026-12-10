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

- **WAL: 4,34 KB/evento** (faixa 3,61–4,51). O gate F1 mediu 2,4 KB em escrita isolada —
  subestimou ~80% porque não incluía inbox/outbox/treatment_result nem índices no caminho completo.
- **Dados persistidos: ~1,42 KB/evento**
  - `record` (partição por business_date): 817 B
  - `inbox`: 123 B
  - `decision`: 160 B
  - `treatment_result`: 160 B
  - `outbox` (por envelope, diluído por evento): 118 B
  - agregados (`aggregate_contribution` + `aggregate_result`): 40 B
- **Mensagens SQS**
  - batch: 1 mensagem por envelope de 200 → **1 msg / 200 eventos**
  - online: **1 msg / evento** (decisão de 2026-12-09: envelopar é exclusivo do batch)

## Projeção diária e mensal (10,3M eventos/dia)

- **WAL: 45,7 GB/dia** → 1,37 TB/mês (reciclado, mas é o I/O e o volume de archive/backup)
- **Storage novo: 14,6 GB/dia** → **439 GB/mês** sem retenção
- **SQS: 350.000 mensagens/dia** (50k batch + 300k online)
- **Commits: ≥350.000/dia** (um por envelope batch, um por evento online)
- **Requisições SQS faturáveis** (send + receive + delete, ~2 por mensagem + long-poll vazio): ~21–23M/mês ≈ **US$ 8–10/mês** a US$ 0,40/M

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
