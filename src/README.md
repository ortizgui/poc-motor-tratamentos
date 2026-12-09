# src

| Projeto | Responsabilidade | Fase |
|---|---|---|
| `Api/` | handler HTTP (formato Lambda-compatível): valida envelope e publica em `ingest.online`; `202` só após publicação durável | F2 |
| `Motor/` | **serviço único**: dois loops de long polling (online/batch), `Classify` única, catálogo em cache com `config_version`, decisão + outbox no mesmo commit, relay por lane | F2 |
| `Workers/` | host genérico + registry de handlers (`validate_contract`, `map_layout`, `enrich_lookup`, `aggregate_window`, `dedupe_upsert`), inbox + efeito + terminal na mesma transação, `WORKER_HANDLERS` | F3 |
| `Loader/` | lê parquet por row group e publica envelopes em `ingest.batch`; grava manifesto de origem | F2 |
| `Shared/` | contratos (envelope, decisão), client de catálogo, métricas, ids | F2 |

Regras de código que o CI precisa cobrar:

- `Classify(...)` é **uma** função, usada pelas duas lanes (AC18). Nada de `if lane` no roteamento.
- Publicação de mensagem nunca acontece fora do outbox.
- Worker nunca confirma SQS antes do commit da transação.
- `event_id` é chave de deduplicação de **mensagem**; identidade de entidade é
  `(source_system, source_id, business_date)`.
