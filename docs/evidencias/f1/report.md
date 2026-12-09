# F1 — gate de escrita (PASS)

Data: 2026-12-09 · Postgres 16.15 local · 3 rodadas por tamanho · lote de 2.000 registros

## O que foi medido

Cada linha grava o que o worker grava por evento, nas 5 tabelas do fluxo real:

`decision` + `outbox` (pendente) + `inbox` + `record` (upsert) + `treatment_result`

Três caminhos:

- `naive_tx` — `BEGIN` por lote, `execute_values` em cada tabela
- `copy_merge` — `COPY` para staging TEMP + `INSERT..SELECT ON CONFLICT` (plano recomendado)
- `copy_direct` — `COPY` apenas na `record`, sem inbox/outbox (referência do teto)

## Resultado (rows/s; mediana, faixa e WAL por registro)

| registros | estratégia | mediana | faixa | WAL/registro |
|---|---|---|---|---|
| 10.000 | `naive_tx` | **2.558** | 2.320 – 2.846 | 2.087 B |
| 10.000 | `copy_merge` | **3.470** | 3.010 – 3.816 | 2.265 B |
| 10.000 | `copy_direct` | **12.193** | 7.778 – 13.132 | 755 B |
| 100.000 | `naive_tx` | **2.242** | 2.173 – 2.422 | 2.090 B |
| 100.000 | `copy_merge` | **3.097** | 3.053 – 3.243 | 2.450 B |
| 100.000 | `copy_direct` | **9.935** | 9.110 – 10.338 | 751 B |
| 300.000 | `naive_tx` | **2.441** | 2.220 – 2.448 | 2.328 B |
| 300.000 | `copy_merge` | **3.728** | 3.545 – 3.740 | 2.401 B |
| 300.000 | `copy_direct` | **12.670** | 12.649 – 12.694 | 752 B |

## Veredito do gate

- Alvo nominal **750 eventos/s** totais e desejável **1.000/s**.
- `copy_merge` entrega **3.728 rows/s** em 300k — **5,0× o nominal** e **3,7× o desejável**, já
  pagando inbox+outbox+índices. **Gate PASS.**
- `naive_tx` também passaria (~2.441/s), mas fica ~1,5× mais lento e não ganha nada em simplicidade
  que compense: `copy_merge` é o caminho do worker.

## Achados que afetam o sizing do RDS existente

1. **WAL por evento: ~2,4 KB** no `copy_merge`. A 10M/dia isso é **~24 GB de WAL/dia** — retenção de
   WAL, backup e IOPS do RDS de produção sentem isso. Precisa entrar no `sizing-aws.md` como delta.
2. `copy_direct` grava **752 B/registro** e chega a 12.670/s: o teto do banco não é o gargalo; o custo
   é o **conjunto de tabelas de controle**, não o registro em si.
3. `copy_merge` grava ~15% **mais** WAL que `naive_tx` e ainda assim é 1,5× mais rápido — o ganho vem
   de menos round-trips e inserts set-based, não de menos log.

## Limites desta medição

- Um processo escritor. Concorrência real (5 handlers, 4+2 processadores) é medida em F3/S1.
- Postgres local em NVMe; RDS com o mesmo vCPU tende a ser mais lento em IO e a cobrar IOPS.
- `COPY` em texto (psycopg2). O worker .NET usa `COPY` binário do Npgsql, que é mais rápido — o número
  aqui é **piso**, não teto.
- Latência e throughput com fila e motor no caminho não estão aqui: isso é S1/S3.

Evidência bruta: `bench_write.csv` (27 medições) e `bench_write.log`.
