# F0 — Compose, emulador e orçamento de recursos

Data: 2026-12-09 · Host: Fedora Asahi aarch64 · Docker 29.5.2 (daemon Alpine, aninhado) · Compose v5.8.1

## Achados de ambiente (mudam o desenho, não são detalhe)

1. **Bind mount do repo não atravessa o daemon.** `./sql:/docker-entrypoint-initdb.d:ro` aparecia
   **vazio** dentro do container (`ignoring /docker-entrypoint-initdb.d/*` no log do postgres).
   Consequência: nada de `-v $(pwd):/work`. Código e SQL vão por `docker cp`
   (`scripts/lib.sh`: `mt_db`, `mt_sync`).
2. **Porta publicada não é alcançável do cliente.** `127.0.0.1:4566` e `:5432` recusam conexão
   mesmo com `0.0.0.0:4566->4566` no `ps`. Só o DNS interno do compose funciona
   (`http://ministack:4566`, `postgres:5432`). Todos os scripts rodam **dentro da rede** pelo
   serviço `tools`.
3. **Compose v2 não estava instalado** (só o binário do daemon). Instalado v5.8.1 em
   `~/.docker/cli-plugins/docker-compose` (31 MB, aarch64).

## O que subiu

| Container | Imagem | Limite | RSS medido |
|---|---|---|---|
| mt-postgres | postgres:16 (16.15 Debian) | 768m | 51 MiB |
| mt-ministack | ministackorg/ministack:latest | 256m | 67 MiB |
| mt-tools | python:3.12-slim | 320m | 39 MiB |

Host no momento da medição: 7.551 MiB total, 2.658 MiB disponíveis, 0 containers de aplicação.

## Schema e catálogo

- 12 tabelas + 7 partições `record_YYYYMMDD` (09→15/12) criadas por `sql/001_schema.sql` e
  `003_partitions.sql`.
- 5 tratamentos semeáveis (`002_seed_catalog.sql`): `map_layout` 50, `validate_contract` 40,
  `enrich_lookup` 30, `aggregate_window` 20 (batch-only), `dedupe_upsert` 10.
- `config_version` em 1.

## Filas

22 no total: 11 de trabalho + 11 DLQ, com `RedrivePolicy(maxReceiveCount=5)`,
`VisibilityTimeout=300`, `ReceiveMessageWaitTimeSeconds=20`.

## Contrato do emulador — 12/12 PASS

Executado por `scripts/smoke_emulator.py` (dentro da rede):

| Check | Resultado |
|---|---|
| S3 put/get | PASS — 2.400 B, put 1,8 ms |
| S3 list / delete | PASS |
| SQS RedrivePolicy + VisibilityTimeout | PASS (2 s no teste) |
| SQS send→receive, 20 amostras | PASS — **p50 3,3 ms · p95 3,6 ms · max 4,4 ms** |
| Visibility bloqueia reentrega | PASS |
| Redelivery após expirar visibilidade (2 s) | PASS — mesmo `MessageId` |
| `change_message_visibility` (renew) | PASS |
| `SendMessageBatch` 10 itens | PASS — 0 falhas |
| Redrive para DLQ após `maxReceiveCount` | PASS — DLQ depth 1, principal 0 |

O p95 de ~3,6 ms é **piso local**. Em AWS a entrega é tipicamente dezenas de ms e o long polling
custa até 20 s de espera por chamada — não transportar esse número para produção (AC13).

## DoD da F0

- [x] Compose v2+ operante
- [x] imagens pinadas por tag (digest pendente: `latest` do ministack e `postgres:16` serão fixados
      no primeiro commit de CI que rodar `docker buildx imagetools inspect`)
- [x] orçamento de recursos definido e medido (acima)
- [x] contrato do emulador (12/12)
- [x] filas e schema criados a partir do catálogo
- [ ] observabilidade uniforme (Prometheus/cAdvisor) — entra junto com o motor (F2), porque hoje não
      há serviço expondo `/metrics`
- [x] smoke

## Próximo passo

F1 (gate): `COPY`+merge vs `INSERT` em lote no mesmo Postgres, 10k/100k/300k, incluindo custo de
`inbox`/`outbox` e índices. Se o banco não sustentar 750 eventos/s equivalentes, o desenho de
escrita muda antes de existir motor.
