# motor-tratamentos

POC de um **motor único de classificação** para duas lanes com contratos diferentes: **batch**
(10 milhões de registros/dia, sem SLA por registro) e **online** (300 mil/dia, p95 ≤ 300 ms).
Mesma função de classificação, catálogo versionado, execução desacoplada por handler × lane e
capacidade medida — tudo em Docker (Postgres 16 + emulador SQS/S3), sem conta AWS.

- **Relatório final:** [`docs/relatorio-final.md`](docs/relatorio-final.md)
- **Resultados por critério de aceite:** [`docs/resultados.md`](docs/resultados.md)
- **Volumetria e projeção:** [`docs/volumetria.md`](docs/volumetria.md)
- **Plano normativo:** [`docs/plano-v9.md`](docs/plano-v9.md)
- **Runbook deste host:** [`docs/runbook-local.md`](docs/runbook-local.md)

---

## O que buscamos resolver

O sistema atual trata registros de duas origens com regras duplicadas: o lote tem um pipeline, o
online tem outro, e cada tratamento novo precisa ser implementado duas vezes. A POC testa se é
possível ter **um único motor de classificação** servindo as duas lanes, com:

1. **Classificação determinística e completa** — todo evento aceito termina em um estado terminal
   (`committed`, `rejected` ou `unrouted`), sem pendência e sem perda.
2. **Idempotência real** — entrega duplicada, replay de lote e falha no meio não podem duplicar
   efeito, contagem ou agregado.
3. **Isolamento de prioridade** — o lote não pode degradar o SLA do online.
4. **Catálogo versionado sem rebuild** — nova versão de tratamento entra em ≤ 5 s, decisões antigas
   preservam a versão com que foram tomadas, rollback sem deploy.
5. **Capacidade comprovada** — 10M batch + 300k online por dia, janela de 4h para o lote e
   **aceite online p95 ≤ 300 ms**. O processamento online é assíncrono (ver abaixo): o SLA é do
   aceite, não do commit.

O número que decide o desenho não é a vazão: é o SLA do online sob saturação do lote.

---

## Arquitetura

```mermaid
flowchart LR
    subgraph ONLINE["Lane online — 1 evento = 1 mensagem"]
        CLIENTE[Cliente] --> API[API .NET<br/>202 só após publicar]
        API --> QI[(ingest.online)]
    end

    subgraph BATCH["Lane batch — 1 mensagem = 200 registros"]
        S3[(Parquet / S3)] --> LOADER[Loader]
        LOADER --> QB[(ingest.batch)]
    end

    QI --> MOTOR[Motor único<br/>Classify + catálogo versionado<br/>decisão + outbox no mesmo commit]
    QB --> MOTOR
    MOTOR --> OUT[(outbox)]
    OUT --> RELAY[Relay]
    RELAY --> TQ[(treatment.&lt;handler&gt;.&lt;lane&gt;)]
    TQ --> W[Worker do handler<br/>inbox + efeito + terminal<br/>1 transação]
    W --> PG[(PostgreSQL 16)]
```

**Fluxo de escrita (o que garante cada propriedade):**

- **Admissão online:** aceita o evento, publica **uma mensagem por evento** no SQS e só então
  responde `202`. Falha de publicação vira `503` — nada de aceite antes da durabilidade.
- **Admissão batch:** 1 mensagem carrega até 200 registros (limite de bytes no plano: 100 KiB alvo,
  256 KiB teto). O worker batch acumula até **1.000 registros por transação**.
- **Motor:** classifica por `priority` desc e `code` asc, grava `decision` + `outbox` **no mesmo
  commit**, e o relay publica por lane. Duplicata de relay é esperada.
- **Worker:** `inbox(event_id)` + efeito + `treatment_result` na **mesma transação**; o ack no SQS
  só acontece depois do commit.
- **Entidade:** upsert por `(source_system, source_id, business_date)` com guarda de versão
  monotônica — revisão velha nunca sobrescreve a nova.
- **Agregado:** contribuição única por `event_id + chave + janela`, somada por delta.
- **Catálogo:** `treatment_definition` imutável por `(code, version)` + ponteiro `config_version`;
  o motor recarrega o snapshot a cada 2 s.

**Lanes não são implementações diferentes.** `allowed_lanes` é elegibilidade; a mesma função
`Classify` atende as duas. O que muda é o contrato de entrega e de SLA.

### Modelo de entrega do online: API assíncrona (202 + notificação)

Decisão de 2026-12-10, depois de medir que o **e2e de 300 ms não se sustenta** quando o lote
satura o banco. O contrato mudou de "responder com o resultado" para "aceitar e notificar":

```mermaid
sequenceDiagram
    participant C as Cliente
    participant A as API
    participant Q as SQS ingest.online
    participant M as Motor + workers
    participant P as PostgreSQL
    participant K as Kafka (desenho, fora da POC)

    C->>A: POST /v1/process {event_id}
    A->>Q: publica 1 evento = 1 mensagem
    Q-->>A: SendMessage OK
    A-->>C: 202 {accepted, event_id}  (não prende conexão)
    Q->>M: processa em background
    M->>P: inbox + efeito + estado terminal (mesma transação)
    P->>K: evento terminal (outbox → tópico)
    K-->>C: notificação (webhook/consumer)
```

- **Aceite** = publicado de forma durável no SQS; `202` só depois disso, `503` se falhar.
- **SLA de 300 ms é do aceite**, e é medido: **p95 8–11 ms sob saturação do lote** (3–4 ms com o
  sistema livre). Passa com ~30× de folga.
- **Conclusão** (até o commit no Postgres) é assíncrona: p95 203 ms livre, **955 ms** com o lote
  saturando. É uma métrica de processamento, com alvo próprio (2 s, por exemplo), não o SLA do
  aceite.
- **Notificação por evento no Kafka** fica no desenho, **fora da POC**: o publisher reaproveita o
  padrão de outbox já provado (estado terminal + evento no mesmo commit → relay publica no tópico),
  exatamente como o relay SQS de hoje.

O que isso não muda: idempotência, reconciliação e ordenação por entidade continuam iguais — o
cliente reusa `event_id` no retry e a notificação é at-least-once, com dedupe no consumidor.

---

## Stack

| Componente | Tecnologia |
|---|---|
| Motor, API, workers | .NET 10 (C#), Npgsql |
| Banco | PostgreSQL 16 (particionado por `business_date`) |
| Filas e objetos | Ministack (emulador SQS/S3), 22 filas com DLQ |
| Carga e medição | Python (boto3, psycopg2), `pg_stat_wal`, `pg_stat_activity` |
| Observabilidade | Prometheus + cAdvisor (profile `obs`), endpoints `/metrics` |

---

## Como rodar

```bash
cp .env.example .env
make up && make db-init && make queues          # infra + schema + 22 filas
docker compose -f docker-compose.yml -f docker-compose.app.yml up -d motor api \
  worker-map worker-validate worker-enrich worker-aggregate worker-dedupe
```

Cenários (rodam dentro da rede do compose, via container `tools`):

```bash
docker exec -e PGPASSWORD=motor mt-tools sh -lc \
  "cd /work && python scripts/run_scenario.py --scenario S3D --out docs/evidencias/f5/run.json"
```

Armadilhas do host (Docker aninhado, filas em memória, URL resolvida no start):
[`docs/runbook-local.md`](docs/runbook-local.md).

---

## Cenários

| ID | Carga | Objetivo |
|---|---|---|
| S0 | 9.700 + 300 | smoke, oráculo, métricas |
| S1 | 97.000 lote isolado | baseline de vazão batch |
| S2 | 3.000 online a 30/s | baseline puro de latência online |
| S3 | 97.000 + 3.000 em 240 s | concorrência real |
| S3D | 200.000 + 3.000 em 60 s | saturação do lote durante toda a rampa online |
| S5 | S3D com o motor sem reserva | concorrência compartilhada vs reservada |
| T3 | S3D com workers dedicados por lane | topologia com compute separado |

`saturação` = eventos online enviados **antes** do último commit do lote. É a única janela em que
as duas lanes disputam o banco.

---

## Resultados medidos

### Vazão do batch

| Cenário | Registros | Tempo | Vazão |
|---|---:|---:|---:|
| S1 isolado | 97.000 | 14,3 s | **6.774 rec/s** |
| S3D sem tuning | 200.000 | 33,5–45,0 s | 4.440–5.972 rec/s |
| S3D tunado (3 rodadas) | 200.000 | 34,4–40,4 s | **5.532 rec/s (mediana)** |

Alvo nominal do plano: 750 eventos/s somados. O lote medido entrega **7×** isso.

### Latência online

| Condição | p50 | p95 | p99 | máx |
|---|---:|---:|---:|---:|
| S2 — 30/s, sistema livre | 124 ms | **203 ms** | 225 ms | 324 ms |
| S3D tunado — sob saturação (n≈900–1.080) | 166–190 ms | **955 ms** (909–989) | 1.106 ms | 1.336 ms |
| S3D sem tuning — sob saturação | — | 971 ms (789–1.025) | 1.163 ms | 1.495 ms |

**Veredito (contrato antigo × novo):** o **e2e** de 300 ms **não se cumpre sob saturação** — 955 ms
de p95, ~3× o alvo. Com o modelo assíncrono adotado em 2026-12-10, o critério passou a ser o
**aceite**: p95 **8–11 ms** sob saturação do lote, ~30× de folga. A conclusão (955 ms) deixa de ser
SLA do cliente e vira métrica de processamento, com alvo próprio a definir (2 s é um ponto de
partida razoável).

### Onde está o gargalo

- 83,1% das amostras do Postgres tinham backend esperando lock; topo `LWLock/WALWrite` (457),
  `IO/WALSync` (46).
- Reduzir o WAL em 30% (tuning de upsert) **não moveu o p95** — o volume não é o único fator;
  sobra contenção no ponto único de escrita, checkpoint e entrega.
- Reservar CPU no motor ajuda (sem reserva: 3.737 ms), workers dedicados por lane ajudam pouco
  (908 ms, n=1). Nenhum dos dois chega a 300 ms.

### Placar dos 21 critérios de aceite

- **PASS (11):** AC1, AC3, AC4, AC5, AC7, AC8, AC9, AC13, AC16, AC17, AC18
- **FAIL perante o texto original (2):** AC2 e AC20 — o e2e de 300 ms não se cumpre (955 ms).
  **Substituídos em 2026-12-10** pelo contrato de aceite, que passa com folga (8–11 ms).
- **PARCIAL (5):** AC6, AC10, AC11, AC14, AC19
- **NOT RUN (3):** AC12 (autoscaler, fora de escopo), AC15 (série por minuto), AC21 (custo AWS)

A reavaliação não apaga a medição: o p95 de 955 ms sob saturação continua sendo o número. O que
mudou foi **o que o cliente espera** — `202` + notificação, não o resultado na mesma conexão.

Detalhe com evidência por linha: [`docs/resultados.md`](docs/resultados.md).

---

## Volumetria

Medido em `pg_stat_wal` e tamanho de relação, não estimado.

### Por evento (com índices)

| Item | Antes do tuning | Depois |
|---|---:|---:|
| WAL | 4,34 KB | **3,03 KB** (−30%) |
| Registros de WAL | 29,5 | 22,1 |
| Dados persistidos | 1,42 KB | 1,50 KB |
| HOT updates | 3,4% | 20,8% |

O que cresce **por evento** (append-only, sem upsert que salve): `inbox` 123 B, `decision` 160 B,
`treatment_result` 160 B, `outbox` 118 B → **~567 B/evento**.
O que cresce **por entidade**: `record` ~800 B, via upsert por `(source_system, source_id,
business_date)` — atualização não cria linha nova.

### Por dia (10,3M eventos: 10M batch + 300k online)

| Recurso | Volume |
|---|---:|
| WAL | **~32 GB/dia** (1,0 TB/mês) |
| Storage (100% entidades novas) | ~13,4 GB/dia |
| Storage (80% atualizações) | ~7,3 GB/dia |
| Storage só das tabelas append-only | 5,8 GB/dia |
| Mensagens SQS | 350.000/dia (50k batch + 300k online) |
| Commits | ≥350.000/dia |
| Custo SQS estimado | ~US$ 8–10/mês |

Sem retenção, as tabelas do pipeline crescem ~400 GB/mês no pior caso. Com retenção de 7 dias nas
tabelas de auditoria, o regime fica em ~40 GB + `record` + agregados.

---

## Projeção: 10 milhões de registros em quanto tempo?

Com a vazão medida de **5.532 registros/s** (mediana de 3 rodadas S3D, lote de 200k):

- **10.000.000 / 5.532 ≈ 1.808 s ≈ 30 minutos.**
- Com o mix de produção (10M batch + 300k online): **~31 minutos**.
- No alvo nominal do plano (750 eventos/s): 3,8 h — dentro da janela de 4 h, com pouco folga.
- Na vazão medida, a janela de 4 h tem **~7× de margem** (30 min contra 3,7 h).

**Ressalva honesta:** o maior volume realmente medido foi 203 mil registros. A linearidade até 10M
é **hipótese**, não medição — checkpoint, autovacuum e crescimento de índice podem degradar a vazão
sustentada. Para transformar em número, é preciso uma rodada de 10M (ou 300k, como o plano previa)
com a mesma régua de WAL e latência.

---

## O que NÃO está provado

- Nada sobre AWS real: SQS/ECS/RDS gerenciados, cold start, IAM, HA, Spot, VPC/AZ.
- Latências absolutas do emulador não são transferíveis.
- Autoscaler (AC12) não implementado; hot-reload de catálogo foi provado (AC7), mas só local.
- T1 não executado; T3 e S5 têm n=1.
- Custo AWS (AC21) tem fórmula e premissas, sem número fechado — depende do baseline do RDS real.
- Linearidade acima de 203k registros.
- **Notificação por evento (Kafka)**: desenho apenas. O caminho outbox → tópico não foi exercitado;
  o que está provado é o outbox → SQS.

---

## Estrutura do repositório

```
docker-compose.yml        # infra: postgres, ministack, prometheus/cadvisor (profile obs)
docker-compose.app.yml    # api, motor, 5 workers
docker-compose.{t1,t3,s5}.yml
sql/                      # schema, seed do catálogo, partições, tuning de record
config/treatments/        # catálogo versionado (5 tratamentos)
src/Api                   # ingestão online (1 evento = 1 mensagem)
src/Motor                 # classificação, catálogo, decision+outbox, relay
src/Workers               # handlers, inbox, upsert, agregado
scripts/                  # cenários, medição, relatório
tests/                    # integração e contrato do emulador
docs/                     # plano, metodologia, resultados, volumetria, evidências
```

---

## Regras que não se negociam

- **Um serviço Motor, uma implementação de `Classify`** para as duas lanes. Lane é metadado
  operacional; `allowed_lanes` é elegibilidade, nunca uma segunda regra.
- **Fila segue handler × lane**; tratamento é configuração versionada.
- **Decisão + outbox no mesmo commit**; **inbox + efeito + terminal na mesma transação**;
  confirmação no SQS só depois do commit.
- **Idempotência por `event_id`**; identidade de entidade é
  `(source_system, source_id, business_date)`; revisão velha nunca sobrescreve a nova.
- **Online é 1 evento por mensagem**; envelopar é estratégia exclusiva do batch.
- Toda conclusão é etiquetada: `medição local`, `hipótese` ou `extrapolação AWS`.
