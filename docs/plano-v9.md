# Plano da POC — v9 (normativo)

> Revisão aprovada em 2026-12-08. As versões v5–v8 ficam superseded; este é o texto que a
> implementação segue. Nenhum recurso AWS é provisionado: tudo roda em Docker.

## 1. Objetivo e hipóteses

Validar localmente, exclusivamente em Docker, um **motor comum de classificação** para
**97.000 registros batch e 3.000 online concorrentes** no cenário principal, com catálogo
versionado e execução desacoplada por **handler × lane**. Stack: .NET 10, PostgreSQL 16,
Ministack (SQS/S3), Python para carga, autoscaler e relatórios.

Hipóteses: H1 classificação determinística e completa · H2 efeitos idempotentes com entrega
duplicada e falhas · H3 isolamento de prioridade do ingresso ao commit · H4 atualização de
catálogo sem rebuild · H5 comparação de topologias com orçamento equivalente · H6 capacidade
local suficiente para os alvos.

O RDS PostgreSQL de destino **já existe em produção**: seu custo fixo não é imputado à solução.
A POC **não comprova** SLA AWS, custo faturado, IAM, HA, cold start, elasticidade real, Spot,
VPC, AZ ou equivalência do emulador.

## 2. Arquitetura e topologias

```
online: cliente → API → ingest.online → Motor único → treatment.<handler>.online → worker → PG
batch:  parquet S3 → Loader → ingest.batch → Motor único → treatment.<handler>.batch → worker → PG
```

**Decisão obrigatória:** **um único serviço Motor** e **uma única implementação de `Classify`**
para as duas lanes. Todas as réplicas consomem ambas as filas e carregam o mesmo catálogo.
Nenhum deploy, código ou catálogo específico por lane. Lane é metadado operacional;
`allowed_lanes` é restrição de elegibilidade, nunca duplicação de regra.

Dois loops assíncronos de long polling independentes entregam trabalho a canais limitados por
lane. Concurrency limiter **reserva capacidade online** e um **mínimo batch**; excedente pode ser
emprestado sob limite de duração, sem ocupar a reserva online quando há backlog. Proibido:
`await` sequencial entre filas, prioridade absoluta, fila interna ilimitada. Prefetch limitado à
capacidade disponível; timeout e cancelamento por lane. Limites fixos configuráveis calibrados em
S1/F1 — nada de scheduler adaptativo antes de medir.

Outbox com relay e seleção/limites por lane no mesmo serviço; **nenhuma fila FIFO interna global**.
Medir atraso de admissão, espera por slot, CPU/GC, pool wait, lock e publish por lane. CPU e GC são
compartilhados: **reserva de concorrência não é isolamento físico** — comprovar em S5.

Uma imagem de worker, registry fechado de handlers. Tratamento é configuração versionada; fila e
deploy seguem **handler × lane**. Não criar serviço por configuração.

| Topologia | Containers | Isolamento |
|---|---|---|
| T1 | 1 processo, cinco handlers | pools internos por lane/handler |
| T2 | 5 processos (um por handler) | pools e limites internos por lane (hipótese inicial) |
| T3 | 9 processos (handler × lane) | compute separado; `aggregate_window` sem lane online |

T1/T2/T3 variam **somente** os workers de execução — nunca a quantidade de serviços de
classificação. T3 é candidato quando T2 não preserva SLA sob contenção; T1 é referência.

**Filas:** 2 ingest + 9 tratamento + DLQ individual = **22**. Para validar mensagem de
`aggregate_window` na lane online, usar contrato negativo — sem consumidor ocioso.

## 3. Contratos e confiabilidade

SQS Standard: ao menos uma entrega, sem ordem. IDs estáveis: `event_id`, `envelope_id`, `run_id`,
`source_system`, `source_id`, `business_date`, `lane`, `schema_version`, `accepted_at`; no roteamento
acrescenta `treatment_code`, `treatment_version`, `handler`, `config_version`. **Lane definida pelo
ingresso confiável**, nunca pelo payload.

- **Envelope:** até 200 registros **e** teto de bytes (alvo 100 KiB, teto 256 KiB com metadados),
  dividindo conforme necessário. Online: microbatch de até 200 registros **ou 20 ms**.
- **API:** confirma aceite só após publicação durável; cliente reutiliza `event_id` em retry.
- **Loader:** registra manifesto de origem e permite replay.
- **Motor:** first-match por prioridade desc e code asc; valida regras/tipos/prioridades/handler no
  carregamento; grava decisão **+ outbox no mesmo commit**; relay com retry e checagem de falhas
  individuais de `SendMessageBatch`; só confirma a origem após persistir decisão/outbox.
  Duplicata no relay é esperada — o worker absorve.
- **Worker:** **uma transação** para inbox(`event_id`) + efeito + estado terminal; confirma SQS só
  após commit. `event_id` ≠ identidade de entidade (`source_system, source_id, business_date`).
  Replay técnico não reaplica efeito; reprocessamento intencional usa `replay_id`/versão explícita.
  Upsert rejeita revisão antiga por `source_version` monotônica. Detectar `event_id` reutilizado com
  payload divergente.
- **Falhas:** transitória → retry com backoff+jitter e renovação de visibilidade, limite + DLQ.
  Erro de negócio → rejeição terminal persistida, deduplicada e auditável (**DLQ não é validação de
  contrato**). Erro permanente de infra/formato → DLQ. **Partial batch failure** refere-se a
  mensagens SQS, não a registros internos.
- Visibility timeout inicial dimensionado pelo tempo máximo + heartbeat do worker.

## 4. Tratamentos e catálogo

| Handler | Batch | Online | Resultado |
|---|---|---|---|
| `map_layout` | 33.950 (35%) | 1.200 (40%) | transformação canônica |
| `validate_contract` | 19.400 (20%) | 600 (20%) | aceite/rejeição por contrato |
| `enrich_lookup` | 19.400 (20%) | 600 (20%) | enriquecimento com referência versionada |
| `aggregate_window` | 14.550 (15%) | 0 | agregação por chave/janela |
| `dedupe_upsert` | 9.700 (10%) | 600 (20%) | estado final determinístico por entidade |

Cada evento segue **um** tratamento; encadeamento fica fora de escopo. Fixture com seed e oráculo
independente define cardinalidade, tamanho, distribuição de chaves, proporção de inválidos,
duplicatas e hits de lookup. Caminho feliz sem inválidos inesperados; cenário negativo com inválidos
conhecidos.

- `aggregate_window`: contribuição única por `event_id` e chave/janela de event time; agregação
  transacional por delta só na inserção inédita. Definir timezone de negócio, janela fixa, política
  de atrasados e critério de fechamento; testar através de vários envelopes e workers.
- `enrich_lookup`: dataset de referência fixado por versão.
- **Catálogo:** `treatment_definition(code, version, handler, priority, allowed_lanes, match_rules,
  params, ...)`; `config_version` é ponteiro de snapshot publicado atomicamente. Versões imutáveis
  preservadas até drenar/replay. Refresh ≤ 5 s; erro de atualização mantém o último snapshot válido e
  emite métrica. Cada decisão fixa versão; retry **não** reclassifica evento já decidido. Testar
  versão antiga em fila após ativação, concorrência e rollback do ponteiro.

## 5. Persistência

Tabelas: catálogo, `decision`/`outbox`, `inbox`/`result`, `record` (particionada por
`business_date`), `record_error`, `aggregate_contribution`, `aggregate_result`, `ingest_run`,
`treatment_run`. Unicidade em tabela particionada inclui a chave da partição.

`COPY` binário (Npgsql) para staging TEMP por conexão ou staging UNLOGGED isolado por
envelope/run — **nunca fonte de verdade**. Deduplicar chaves no lote antes do `ON CONFLICT`
(escolher revisão vencedora). Efeito e inbox na mesma transação; evitar replay que incremente o
agregado de novo. Concorrência resolvida por constraints, não por lock aplicacional. Limpeza por
`DELETE WHERE run_id` (TRUNCATE não aceita filtro) ou recriação controlada do banco de teste.

**Orçamento de conexões:** soma dos máximos por réplica + API/motor/relay/observabilidade/admin
≤ `max_connections` − reserva administrativa. Pools por lane não isolam locks, IO ou CPU: reservar
conexões online, limitar concorrência batch, medir locks, pool wait, commit, WAL e buffers. Testar
contenção deliberada antes de considerar banco separado.

## 6. Carga e régua de capacidade

Produção: 10M batch + 300k online/dia = **97,09% / 2,91%**. Simulação arredondada 97/3.

| Volume | Batch | Online |
|---|---|---|
| Smoke | 9.700 | 300 |
| Principal | 97.000 | 3.000 |
| Confirmação | 291.000 | 9.000 |

Meta global: **700–1.000 eventos únicos corretamente concluídos/s** somando lanes, sem contar
duplicatas. 700 = piso técnico, **750 = alvo nominal**, 1.000 = capacidade desejável (não teto).
A janela de 4h para 10M exige **694,45 batch/s**; com 97/3 simultâneo, **715,93 eventos/s totais**.

S3: 97k batch liberados em t0 + 3k online **open-loop** durante 100 s (30/s), simultâneos.
S4: 291k em t0 + 9k em 300 s. Registrar aceite→commit, total desde t0, vazão global/lane/handler/
estágio. Se o batch drenar antes, **reportar a sobreposição real** — não atrasar artificialmente.
S5 usa mix de stress 90/10 (90k + 10k em 100 s), separado do nominal.

S11 (substitui teste de saturação): taxas globais **700/750/1.000 por 100 s** (70k/75k/100k, 97/3),
verificando goodput, backlog, latência e reconciliação. Confirmar o patamar nominal com 300k
(400 s a 750/s) se necessário. Gerador open-loop, aquecimento separado, drenagem medida.
**Capacidade acima do patamar testado é desconhecida.** Nenhum teste de milhões é obrigatório.

## 7. Cenários

| ID | Carga / variante | Objetivo |
|---|---|---|
| S0 | 9.700 + 300 | smoke, oráculo e métricas |
| S1 | 97k batch isolado | baseline de vazão batch |
| S2 | 3k online isolado, 30/s | baseline de latência online |
| S3 | 97k + 3k em 100 s | principal, concorrência real |
| S4 | 291k + 9k em 300 s | confirmação proporcional |
| S5 | 90k + 10k em 100 s | concorrência compartilhada × reservada; stress online |
| S7 | 10k + duplicatas, falhas antes/depois do commit e do ack, poison/redrive | corretude e recuperação |
| S8 | 10k + hot reload, backlog antigo e rollback | versionamento |
| S9 | S3 em T1/T2/T3 | comparação com orçamento equivalente |
| S10 | 10k concentrados em um handler | isolamento e escala assimétrica |
| S11 | 70k/75k/100k a 700/750/1.000/s | capacidade suficiente, não teto |

Repetir 3× os decisivos (S3, S9, S11 nominal); S4 conforme estabilidade. Corretude: testes pequenos
e determinísticos. Evitar repetir carga plena sem necessidade.

## 8. Critérios de aceite

- **AC1** manifesto de `event_id` únicos = roteados + unrouted disjuntos; zero discrepância.
- **AC2** online e2e p95 ≤ 300 ms e p99 ≤ 1 s **em cada janela de chegada de 30 s**, incluindo
  rejeições terminais; sucesso/rejeição/timeout reportados separados; sem coordinated omission.
- **AC3** S3/S4 concluem todos os eventos; backlog visível/inflight/outbox zero; tempo total e
  goodput medidos (referência 100k/750 ≈ 133,3 s; 300k/750 = 400 s, não é SLA rígido).
- **AC4** reconciliação por ID: aceitos = committed + rejected + unrouted + DLQ (terminais
  mutuamente exclusivos, sem pendência); zero OOM; DLQ de envelope reconciliada por IDs contidos.
- **AC5** duplicação e falhas preservam hash canônico, resultados por handler, erros e agregados
  por chave/janela vs oráculo, além de contagem e `sum(amount)`; revisões fora de ordem validadas.
- **AC6** CPU/memória por serviço e host, conexões, pool wait, locks, IO, WAL, swap, lag.
- **AC7** snapshot novo observável ≤ 5 s; eventos já roteados conservam versão; rollback sem rebuild.
- **AC8** ≥ 3 rodadas nos testes decisivos; valor por rodada, mediana e amplitude; IC95 só com
  método e unidade amostral explícitos (3 rodadas não provam robustez).
- **AC9** com backlog batch e online concorrente, batch ≥ **210 registros/s** (30% × 700) por janela
  móvel de 60 s após startup definido; reportar % do baseline isolado e por handler.
- **AC10** falha de worker isolada não para os outros handlers; recuperação e impacto no SLA medidos.
- **AC11** T1/T2/T3 com orçamento e coleta equivalentes; throughput/lane/p95/p99/CPU/RSS/falhas.
- **AC12** autoscaler responde em ≤ 2 ciclos + startup observado; converge com cooldown/histerese;
  sem flapping (≤ 2 inversões em 5 min após estabilização); scale-in com drenagem graciosa.
- **AC13** cada conclusão classificada: medição local, hipótese ou extrapolação AWS.
- **AC14** os seis tempos da seção 9, com amostras/quantis por lane/handler.
- **AC15** série por minuto sem buracos (incluindo zeros), entrada/saída, backlog e recurso.
- **AC16** teste negativo e redrive verificam estados finais e ausência de efeito duplicado.
- **AC18** um único serviço Motor e catálogo; contrato prova que payload equivalente elegível nas
  duas lanes recebe a mesma classificação e versão; réplicas do mesmo serviço permitidas.
- **AC19** goodput global e por lane/handler/estágio; tempo total dos 100k e 300k; picos de 1 s e
  séries de 60 s; conciliação por `event_id` e identificação do gargalo.
- **AC20** executar S11 e validar 750 eventos/s nominais com SLA online e backlog estável; medir 700
  e 1.000/s sem buscar saturação; reportar custo por milhão e capacidade por topologia.
- **AC21** estimativa incremental AWS com o RDS existente excluído do custo fixo; deltas de banco
  explícitos; premissas e preços datados; custo por milhão/rodada/mês nos três patamares.
- **AC17** gates de recurso e de corretude antes de carga plena; falha registrada, nunca AC relaxado.

## 9. Métricas

| Métrica | Definição |
|---|---|
| `run_total_s` | t0 de liberação/início de geração → último estado terminal |
| `batch_drain_s` | t0 do batch → último terminal; adicional pós-último enqueue |
| `online_e2e_ms` | chegada agendada/real → terminal (registrar ambas) |
| `batch_e2e_ms` | disponibilidade no arquivo em t0 → terminal |
| `process_ms` | início de consumo → commit terminal (tentativa e duração total separadas) |
| `ingest_ms` | aceite → publicação confirmada na fila de tratamento |

Decompor e2e em: ingresso, espera motor, classificação, espera outbox, espera worker,
execução/pool/commit, retry. Relógio monotônico para durações; timestamps por registro **sem
sobrescrever o primeiro aceite** em retry. Quantis por registro e por janela — nunca média de p95.
`run_total`/`batch_drain` são **uma amostra por rodada**: não reportar p99 disso.

Counters obrigatórios: `accepted_unique_total`, `classified_unique_total`, `routed_unique_total`,
`treated_unique_total`, `committed_success_unique_total`, `expected_rejected_total`,
`terminal_unique_total`, `duplicate_attempts_total`, `retry_attempts_total`. Totais exatos vêm da
reconciliação; counters de telemetria podem resetar e não substituem manifesto. Reportar mensagens e
eventos separadamente, bytes/s, tamanho de envelope, filas visível/inflight, outbox pendente e
backlog lógico por estágio.

Warmup separado e restaurado; cold start do batch medido desde t0 (não descartado). Invalidar rodada
só por critério pré-definido (workload externo identificado), preservando evidência. Randomizar
ordem das topologias; mesma seed e mesmo dataset. Evidência em `docs/evidencias/<run-id>/`.
Histogramas com buckets adequados ao SLA; nada de label de alta cardinalidade (`event_id`).

## 10. Autoscaling, recursos e fidelidade

`backlog por task = visíveis / tasks running`; alvo = orçamento de espera / tempo médio de
processamento por task efetiva, ajustado à concorrência e ao perfil do envelope. Para envelopes
heterogêneos, usar também registros/s e backlog de registros/idade.

- T1/T2: escala acoplada às filas (demanda por lane/handler, limite dominante ponderado) — não
  afirmar escala independente. T3 escala cada fila separadamente.
- Online mínimo 1 por unidade ativa; batch pode ir a zero se o teste comprovar wake-up.
- Cooldown, max replicas e orçamento global de CPU/RAM/DB. Autoscaler CLI local com allowlist
  explícita; nada de docker socket implícito.

**F0 checa:** Compose v2, arquitetura de host/imagens, compatibilidade SQS/S3 e capacidades reais do
emulador (DLQ/redrive, visibilidade, renew, delete, falha parcial, métricas aproximadas). Tags/digests
pinados, nunca `latest`. **Não alegar equivalência de ESM real.**

Host informado: 8 vCPU / 7,5 GB / ~2,9 GB livres (**medir de novo em F0**). Limites da v5 em T2
somavam 2.432 MiB; T3 com 10 workers sem Prometheus somaria 3.040 MiB. Com 9 workers, motor único,
gerador e relay o orçamento é apertado: recalcular por perfil, medir RSS real, limite de GC do .NET,
process count, overhead do Docker, memória disponível, swap e CPU. Reservar margem para gateway e
SO; não desabilitar Prometheus só em T3 — usar coleta uniforme ou host maior/rodada reduzida
rotulada. `mem_limit` = `memswap_limit` quando suportado; registrar cgroups e limites efetivos.

### 10.1 Custo incremental AWS

Premissa obrigatória: **RDS de destino já existe e é compartilhado**. Instância, storage já alocado
e Multi-AZ existente ficam **fora** do custo incremental. Não provisionar RDS novo. Medir impacto em
CPU, conexões, locks, IOPS, throughput, WAL, storage (inbox/outbox, índices, retenção), backups e
latência das cargas existentes. Sem baseline de produção, marcar capacidade e delta como **não
validados**. Cobrar apenas a diferença se precisar ampliar classe/storage/IOPS/backup. Não presumir
cobrança por I/O em RDS PostgreSQL gp3 — usar a modalidade efetiva.

`custo por milhão = custo incremental do período / eventos únicos concluídos × 1M`. Reportar custo
variável por rodada, fixo ocioso mensal e total mensal, sem dupla contagem. Comparar T1/T2/T3 só
entre candidatos que atendem corretude e SLA, nos três patamares (mínimo que atende SLA, 750/s,
1.000/s). Registrar região, arquitetura, preços oficiais datados, moeda, 30 dias = 309M eventos
(300M batch + 9M online), picos, horas ociosas, escala min/max, retries, retenção e descontos.
Baseline on-demand, região real a confirmar. **Sem credenciais/região/configuração do RDS, não
emitir valor monetário fictício.**

## 11. Fases e gates

- **F0 (0,5–1 dia):** Compose, imagens pinadas, orçamento de recursos, testes de contrato do
  emulador, observabilidade uniforme, fixture/oráculo, smoke.
- **F1 (1 dia):** benchmark `COPY`+merge vs insert em lote para 10k/100k/300k, incluindo
  inbox/outbox, índices, WAL, transações concorrentes e leituras de referência.
  **Gate:** banco compatível com 750/s nominais e 1.000/s desejáveis, por custo de handler — não só
  inserts/s. Falhou → corrigir escrita/sizing antes de F2.
- **F2 (1–2 dias):** entrada, motor único com polling independente e reservas internas, catálogo,
  decision/outbox, fan-out, testes de paridade de regras.
- **F3 (2 dias):** handlers, inbox, persistência, snapshots, falhas determinísticas, reconciliação;
  S0/S1 antes de S3.
- **F4 (1–2 dias):** prioridade, S5/S9/S10/S11, autoscaler, recursos.
- **F5 (1–2 dias):** carga primária, confirmação nominal, regressões, repetições, custo nos
  patamares, evidências, relatório PASS/FAIL/NOT RUN por AC, sizing AWS marcado.

Estimativa: **5–8 dias úteis**, dependente do gate de host e do tempo de execução.

## 12. Referências oficiais

ECS backlog por task · ECS target tracking · Lambda SQS error handling · Lambda SQS configuration ·
SQS SendMessageBatch · preços RDS/Fargate/SQS/calculator.aws (URLs na seção 12 do texto aprovado;
capturar preço e premissa na execução).

## 13. Premissas a confirmar com o negócio

SLA 300 ms/1 s · janela de 4h · semântica de latest-revision · destino de rejeições · janela e
atribuição temporal da agregação · replays intencionais · retenção. A POC pode começar com fixtures
sintéticas explícitas, mas **não promove essas premissas a contrato de produção** sem aprovação.
Corretude primeiro; escolha definitiva T1/T2/T3 só depois das medições.
