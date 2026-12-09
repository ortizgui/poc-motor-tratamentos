# F2 — motor único (classificação + outbox + relay)

Data: 2026-12-09 · .NET 10 · Postgres 16 · Ministack SQS

## O que está implementado

- **Um serviço Motor** (`src/Motor`), uma única função `Classifier.Classify` usada pelas duas lanes.
- Dois **loops de long polling independentes** (online/batch), cada um com canal limitado
  (256/128) e processadores próprios (4 online / 2 batch) — nada de `await` sequencial entre filas.
- **Catálogo versionado** com refresh por `config_version` a cada 2 s; erro mantém o último snapshot.
- **Decisão + outbox no mesmo commit**; relay por lane com `FOR UPDATE SKIP LOCKED` e
  `SendMessageBatch` de até 10 por fila.
- Fan-out por **(handler, lane)**: 1 envelope de saída por grupo, não 1 mensagem por registro.
- `/metrics` em formato Prometheus na 9464.

## Bugs encontrados e corrigidos (todos pegos por teste, não por leitura)

1. **Npgsql não aceita DSN em URI** — `postgresql://...` derrubava o host no start. Normalização
   URI→key=value em `Program.cs`.
2. **AWSSDK v4 devolve `null`** (não lista vazia) em `ReceiveMessage` sem mensagens →
   `NullReferenceException` em loop. Guarda com `?? new List<Message>()`.
3. **`AddHostedService` deduplica por tipo**: a segunda lane (mesmo tipo `LaneConsumer`) nunca
   subia. Registro via `AddSingleton<IHostedService>` resolve.
4. **Consumir antes do catálogo**: no restart com backlog, 1.000 registros caíram em `unrouted`
   porque as lanes subiam antes do snapshot. Agora a lane espera `catalog.Version >= 0`.
   Evidência depois do fix: `motor_unrouted_total{lane="batch"}` ausente (zero).

## Provas

`motor_e2e.log` — 20 envelopes × 50 registros em `ingest.batch`:

- AC1: **1.000/1.000 decisões** (nenhum registro perdido)
- outbox drenado (100 envelopes publicados = 20 × 5 handlers)
- fan-out exato: map 250, validate 250, enrich 250, aggregate 125, dedupe 125

`lane_parity.log` — AC18:

- 7 tipos elegíveis nas duas lanes com **mesmo `treatment_code` e mesma versão**
- `settlement_delta` (allowed_lanes=[batch]) publicado em online → **unrouted**, como contrato negativo

`/metrics` depois da rodada: `classified_total{batch}=1008`, `classified_total{online}=7`,
`unrouted{online}=1` (o registro do contrato negativo), `relay_published{batch}=105`.
