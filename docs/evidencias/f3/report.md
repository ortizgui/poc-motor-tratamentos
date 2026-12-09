# F3 — workers: inbox, efeito e estado terminal

Data: 2026-12-09 · .NET 10 · 5 workers T2 · Postgres 16 · Ministack SQS

## O que está implementado

- **Uma imagem, cinco processos** (T2): `map_layout`, `validate_contract`, `enrich_lookup`,
  `aggregate_window` (batch-only), `dedupe_upsert`. Config por `WORKER_HANDLERS` / `WORKER_LANES`.
- Handlers **puros** (`Evaluate(record, lane) -> Outcome`); o efeito é aplicado pelo `Store`.
- **Uma transação por envelope**: staging `TEMP` → `COPY` binário → inbox(event_id) →
  resultado terminal → efeito → (agregação, quando o handler é `aggregate_window`).
- **Idempotência**: o `INSERT … ON CONFLICT DO NOTHING RETURNING` no `inbox` define quais
  `event_id` são novos; só eles recebem efeito. Replay não altera nada.
- **Revisão monotônica**: `ON CONFLICT … WHERE EXCLUDED.source_version > record.source_version`.
- **Rejeição terminal** para erro de negócio (contrato, chave ausente, referência inexistente);
  DLQ fica para falha de infra.
- `ref_customer` com 1.000 linhas versionadas (`sql/004_reference.sql`) para o `enrich_lookup`.

## Resultado (evidência em `workers_e2e.log`)

168 registros publicados direto nas filas de tratamento:

| tratamento | committed | rejected |
|---|---|---|
| map_layout | 50 | 5 |
| validate_contract | 40 | 5 |
| enrich_lookup | 40 | 5 |
| aggregate_window | 20 | — |
| dedupe_upsert | 3 | — |

- inbox **168/168** e `record` **151** linhas (só committed; 3 revisões da mesma entidade = 1 linha)
- agregado por chave/janela: **total 250,00 em 20 contribuições** (20 × 12,5)
- versão monotônica: revisão v1 (999) publicada depois de v2 (250) **não sobrescreveu**
- **replay do lote inteiro**: inbox 168, record 151, agregado 250 — nada mudou

## Bugs encontrados nesta fase

1. **Worker batch-only morria no start**: `GetQueueUrl` da lane online de `aggregate_window`
   lançava e derrubava o host. Agora a descoberta é por `ListQueues` e lane inexistente é ignorada.
2. **Upsert com duas revisões do mesmo registro no mesmo lote**: `ON CONFLICT DO UPDATE cannot
   affect row a second time`. Resolvido com `DISTINCT ON (…, business_date) … ORDER BY source_version DESC`
   — a revisão vencedora é escolhida no lote, como o plano mandava.
3. **Imagem por serviço**: cada worker tem tag própria; rebuildar só um deixava os outros com
   código antigo. O build do compose agora cobre todos (registrado no runbook).
4. **Purge não remove mensagem in-flight**: rodada anterior contaminava a contagem. O teste passou a
   **recriar** as filas de tratamento no início.

## Memória

`mt-worker-map` e `mt-worker-aggregate`: ~53 MiB cada com limite de 160 MiB — folga confortável
para o orçamento de T2 (5 × 160 = 800 MiB).

## Limites

- Teste publica direto nas filas de tratamento (isola o worker do motor). O caminho completo
  motor → worker é medido em S1/S3.
- Sem concorrência: um envelope por vez por lane. Throughput agregado vem em F4/F5.
