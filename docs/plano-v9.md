# POC — Motor de Tratamentos (batch + online) — Plano de validação v9

Data: 2026-12-08 | Revisão da v8: simulação proporcional e capacidade limitada | Status: proposta para implementação, condicionada aos gates F0/F1.
Nenhum recurso AWS ou repositório provisionado. Preservar as versões v5, v6, v7 e v8 como histórico.

## 1. Objetivo e hipóteses

Validar localmente, exclusivamente em Docker, um motor comum de classificação para 97.000 registros batch e 3.000 online concorrentes no cenário principal, com catálogo versionado e execução desacoplada por handler/lane. Usar .NET 10, PostgreSQL 16, Ministack SQS/S3, Python para carga, autoscaler e relatórios.

Hipóteses: (H1) classificação determinística e completa; (H2) efeitos idempotentes mesmo com entrega duplicada e falhas; (H3) isolamento de prioridade do ingresso ao commit; (H4) atualização de catálogo sem rebuild; (H5) comparação de topologias com orçamento equivalente; (H6) capacidade local suficiente para os alvos.

RDS PostgreSQL de destino já existe em produção: não imputar seu custo fixo à nova solução. Medir consumo de recursos local e estimar preços AWS de forma auditável. Não comprova SLA AWS, custo real faturado, IAM, HA, cold start, elasticidade real, Spot, VPC, AZ ou equivalência do emulador. Nenhuma dessas conclusões será extrapolada como medição.

## 2. Arquitetura e topologias

Cliente online → API → ingest.online → Motor único → treatment.<handler>.online → worker online → PostgreSQL.
Parquet S3 → Loader → ingest.batch → Motor único → treatment.<handler>.batch → worker batch → PostgreSQL.

Decisão obrigatória: um único serviço Motor e uma única implementação de classificação para ambas as lanes. Todas as réplicas do mesmo serviço consomem ambas as filas e carregam o mesmo catálogo central. Nenhum deploy, código ou catálogo específico para online/batch. Lane é metadado operacional, nunca uma segunda implementação de regra; allowed_lanes é restrição de elegibilidade explícita, não duplicação de regra.

Dentro do mesmo processo, dois loops assíncronos de long polling independentes entregam trabalho para canais limitados por lane. Concurrency limiter reserva capacidade online e um mínimo batch; capacidade excedente pode ser emprestada sob limite de duração do trabalho, sem ocupar a reserva online quando houver backlog. Não usar await sequencial entre filas, prioridade absoluta ou fila interna ilimitada. Prefetch limitado à capacidade disponível; timeout e cancelamento por lane. Começar com limites fixos configuráveis, calibrados em S1/F1; evitar scheduler adaptativo complexo antes de medir. A mesma função Classify recebe eventos das duas lanes. Pools/conexões reservadas e relay outbox com seleção e limites por lane no mesmo serviço; nenhuma fila FIFO interna global. Medir atraso de admissão, espera por slot, CPU/GC, pool wait, lock e publish por lane. CPU e GC continuam compartilhados: reserva de concorrência não equivale a isolamento físico; comprovar por S5, não presumir SLA.

Se houver implantação AWS com Lambda, um único handler/deploy e dois event source mappings para o mesmo motor podem ser avaliados, com limites de concorrência por mapping e concorrência reservada dimensionada; verificar limites/latência reais posteriormente. Se a reserva interna não atingir SLA, ajustar lotes, limites, escalabilidade horizontal do mesmo serviço e capacidade do banco; não criar motor por lane automaticamente.

Uma imagem de worker, registry fechado de handlers. Tratamento é configuração versionada; fila e deploy seguem handler × lane, e tratamentos com perfil/SLO/permissão diferentes podem exigir isolamento adicional. Não criar serviços por cada configuração por padrão.

| Topologia | Worker | Isolamento |
|---|---|---|
| T1 | 1 processo, cinco handlers | pools internos por lane/handler |
| T2 | 5 processos, um por handler | pools e limites de concorrência internos por lane |
| T3 | 9 processos, por handler × lane | compute separado; aggregate_window não tem lane online |

As topologias T1/T2/T3 variam somente os workers de execução, nunca a quantidade de serviços de classificação. T2 é hipótese inicial, não decisão final de produção. T3 é candidato quando T2 não preserva SLA sob contenção. T1 é referência. Comparar com CPU, memória, conexões totais, configuração de banco, carga, sementes e observabilidade equivalentes; segunda comparação com sizing independente é opcional e deve ser separada. Um único serviço Motor, com configuração idêntica em todas as comparações de workers. S5 compara concorrência interna compartilhada versus reservada, sem duplicar motor.

Filas: 2 ingest + 9 de tratamento + DLQ individual por fila (22 no total). Se for necessário validar mensagens de aggregate_window online, usar contrato negativo, sem criar consumidor ocioso.

## 3. Contratos e confiabilidade

SQS Standard: entrega pelo menos uma vez, sem garantia de ordenação. IDs estáveis: event_id, envelope_id, run_id, source_system, source_id, business_date, lane, schema_version, accepted_at; no roteamento acrescentar treatment_code, treatment_version, handler e config_version. Lane definida pelo ingresso confiável, não pelo payload arbitrário.

Batch: até 200 registros/envelope, limitar também bytes serializados (alvo 100 KiB, teto conservador 256 KiB incluindo metadados), dividir conforme necessário. AWS atualmente permite 1 MiB, mas confirmar limite do emulador e de SendMessageBatch. Online: microbatch de até 200 registros ou 20 ms, o que ocorrer primeiro. API confirma aceite somente após publicação durável; cliente reutiliza event_id em retry. Loader registra manifesto de origem e permite replay.

Motor: classificação first-match por prioridade decrescente e code ascendente. Validar regras, tipos, prioridades, referências e handler no carregamento. Registrar decisão por event_id antes do envio com transactional outbox (decisão e mensagens pendentes no mesmo commit); publicar em relay com retry e conferir falhas individuais de SendMessageBatch; só confirmar origem após persistência da decisão/outbox. Duplicata no relay é esperada; worker deve absorvê-la. Medir custo do outbox, inclusive lag.

Worker: transação única para inbox de event_id + efeito de negócio + estado terminal; confirmar SQS somente após commit. Chave de processamento inclui run_id no ambiente de teste e identidade lógica/versionamento de replay explicitamente definido; não confundir event_id com chave de entidade (source_system, source_id, business_date). Replays técnicos não reaplicam efeito; reprocessamento intencional usa versão/replay_id separado e política explícita. Upsert rejeita revisões antigas com source_version monotônica; sem revisão confiável, definir regra determinística antes de implementar. Detectar event_id reutilizado com payload divergente.

Falhas transitórias: retry com backoff/jitter e visibilidade renovada pelo worker; limites e DLQ. Erro de negócio (registro inválido): persistir rejeição terminal, deduplicada e auditável; não usar DLQ como validação de contrato. Erro permanente de infraestrutura/formato não recuperável: DLQ. Partial batch failure refere-se a mensagens SQS, não a registros internos. No Docker, simular deletes individuais e reentrega; na Lambda validar configuração específica separadamente. Visibility timeout inicial ajustado a tempos máximos e heartbeat de worker; recomendação AWS de configuração ESM e retries considerada em sizing.

## 4. Tratamentos e catálogo

| Handler | Batch | Online | Resultado esperado |
|---|---:|---:|---|
| map_layout | 33.950 (35%) | 1.200 (40%) | transformação canônica e mapeamento |
| validate_contract | 19.400 (20%) | 600 (20%) | aceitação/rejeição por campos, tipos e domínio |
| enrich_lookup | 19.400 (20%) | 600 (20%) | enriquecimento com referência versionada |
| aggregate_window | 14.550 (15%) | 0 | agregação por chave/janela de negócio |
| dedupe_upsert | 9.700 (10%) | 600 (20%) | estado final determinístico por entidade |

Por padrão, cada evento segue somente um tratamento. Encadeamento de tratamentos fica fora de escopo. Definir cardinalidade, tamanho de payload, distribuição de chaves, proporção de inválidos, duplicatas e hits de lookup em fixture com seed e oráculo independente. Caminho feliz sem inválidos inesperados; cenário negativo com inválidos conhecidos.

aggregate_window usa contribuição única por event_id e chave/janela de event time; agregação transacional por delta apenas na inserção de contribuição inédita. Definir UTC ou timezone de negócio, janela fixa, política de eventos atrasados e critérios para fechamento; testar agregação através de vários envelopes e workers. Enriquecimento usa dataset de referência fixado por versão.

Catálogo: treatment_definition(code, version, handler, priority, allowed_lanes, match_rules, params, ...), config_version como ponteiro de snapshot publicado atomicamente. Versões imutáveis preservadas até drenar/replay. Refresh ≤5 s; erro de atualização mantém último snapshot válido e emite métrica. Cada decisão fixa versão; retry não reclassifica evento já decidido. Testar versão antiga em fila após ativação, concorrência e rollback do ponteiro.

## 5. Persistência

Postgres 16: tabelas de catálogo, decision/outbox, inbox/result, record (particionado por business_date), record_error, aggregate_contribution, aggregate_result, ingest_run e treatment_run. Unicidade de tabela particionada inclui chave da partição. Índices e retenção explicitados antes do F1.

COPY binário via Npgsql para staging TEMP por conexão ou staging UNLOGGED isolado por envelope/run; nunca fonte de verdade. Deduplicar chaves dentro do lote antes de ON CONFLICT (escolher revisão vencedora). Mesma transação para efeito e inbox; evitar replay que incremente agregado novamente. Concorrência entre transações deve usar constraints e tratamento de conflito. Limpeza por DELETE WHERE run_id ou recriação controlada de banco de teste; TRUNCATE não aceita filtro. Dados de referência e catálogo restaurados por fixture.

Orçamento de conexões global: somatório de máximos por réplica + API/motor/relay/observabilidade/admin ≤ max_connections - reserva administrativa. Pools por lane não garantem isolamento de locks, IO ou CPU; reservar conexões online e limitar concorrência batch, medir locks, pool wait, latência de commit, WAL e buffers. Testar lock contention deliberada antes de considerar banco separado.

## 6. Carga e régua de capacidade

Produção: 10M batch + 300k online/dia = 97,09% batch e 2,91% online. Simulação arredondada 97/3; não pressupõe que mix diário seja igual ao pico concorrente. 

| Volume | Batch | Online |
|---|---:|---:|
| Smoke 10.000 | 9.700 | 300 |
| Principal 100.000 | 97.000 | 3.000 |
| Confirmação 300.000 | 291.000 | 9.000 |

Meta global: 700–1.000 eventos únicos corretamente concluídos/s, somando lanes, sem contar duplicatas. 700 é piso técnico aproximado; 750 é alvo nominal recomendado, 1.000 é capacidade desejável, não teto ou exigência de saturação. A janela de 4h para 10M batch exige 694,45 batch/s; com mix 97/3 simultâneo, exige 715,93 eventos/s totais, arredondar para 716; 700 totais isoladamente não garante janela. A 750 totais, batch nominal 727,5/s; a 1.000, 970/s. Validar prazo de negócio por lane separadamente.

S3: liberar 97k batch em t0; gerar 3k online open-loop durante 100s (30/s), simultaneamente. S4: 291k batch em t0 + 9k online em 300s. Registrar tempo de aceite até commit, total desde t0, vazão global/por lane/handler/estágio; se batch drenar antes do online, reportar sobreposição real, não artificialmente atrasar processamento. S5 usa mix stress 90/10 (90k batch+10k online em 100s, 100/s), separado do mix nominal.

S11 substituído por teste de capacidade limitada: oferecer taxas globais 700, 750 e 1.000/s por 100s, total 70k/75k/100k, mix 97/3; verificar goodput, backlog, latência e reconciliação. Não buscar saturação máxima; parar ao atingir faixa desejada. Confirmar patamar nominal com 300k eventos (400s a 750/s) se necessário; usar gerador open-loop, aquecimento separado e medir drenagem. A capacidade acima do patamar testado é desconhecida. Nenhum teste de milhões de registros obrigatório.

## 7. Cenários

| ID | Carga / variante | Objetivo |
|---|---|---|
| S0 | 9.700 + 300 | smoke, oráculo e métricas |
| S1 | 97k batch isolado | baseline de vazão batch |
| S2 | 3k online isolado, 30/s | baseline de latência online |
| S3 | 97k + 3k em 100s | principal, concorrência real |
| S4 | 291k + 9k em 300s | confirmação proporcional |
| S5 | 90k + 10k em 100s | concorrência compartilhada versus reservada, stress online |
| S7 | 10k + duplicatas, falhas antes/depois do commit e ack, poison message/redrive | corretude e recuperação |
| S8 | 10k + hot reload, backlog antigo e rollback | versionamento |
| S9 | S3 em T1/T2/T3 | comparação com mesmo orçamento |
| S10 | 10k com concentração em um handler | isolamento e escala assimétrica |
| S11 | 70k/75k/100k a 700/750/1.000/s | capacidade suficiente, não teto |

Repetir 3 vezes os testes decisivos S3, S9, S11 nominal; confirmação S4 conforme estabilidade. Testes de corretude pequenos e determinísticos. Evitar repetir carga plena quando desnecessário.

## 8. Critérios de aceite

AC1: manifesto de event_id únicos = roteados + unrouted disjuntos; zero discrepância; unrouted esperado definido por fixture.
AC2: online e2e p95 ≤300 ms e p99 ≤1 s em cada janela de chegada de 30 s (reportar n), incluindo rejeições terminalmente tratadas; reportar separadamente sucesso/rejeição/timeout. Carga entregue conforme rampa, sem coordinated omission. Falha se sucesso condicionado a descarte/atraso do gerador.
AC3: S3/S4 concluir todos os eventos, backlog pendente/visível/inflight/outbox zero; medir tempo total e goodput. Referência 100k/750 ≈133,3s, 300k/750=400s, sem confundir com SLA rígido. S11 comprova vazão sustentada nominal.
AC4: reconciliação por ID: aceitos = committed + rejected + unrouted + DLQ (estados terminais mutuamente exclusivos, sem pendências); zeros inesperados, zero OOM. Contagens de tentativas/mensagens separadas; DLQ de envelope reconciliada por IDs nele contidos.
AC5: duplicação e falhas preservam hash de estado canônico, resultados por handler, erros e agregados por chave/janela frente ao oráculo, além de contagem e sum(amount). Validar revisões fora de ordem.
AC6: CPU/memória por serviço e host, conexões, pool wait, locks, IO, WAL, swap, lag e pressão de recursos.
AC7: snapshot novo observável ≤5 s da publicação; eventos já roteados conservam versão; retorno à versão anterior sem rebuild.
AC8: ≥3 rodadas independentes nos testes de desempenho decisivos; mostrar valor por rodada, mediana e amplitude. IC95 apenas com método e unidade amostral explícitos; com 3 rodadas não usar IC como prova robusta. Aumentar repetições se resultado instável/perto do limite.
AC9: enquanto houver backlog batch e online concorrente, batch ≥210 registros/s (30% ×700 como piso de proteção, não como meta de negócio) por janela móvel de 60 s após startup previamente definido; reportar também percentagem do baseline isolado e por handler. Não penalizar fila naturalmente vazia.
AC10: falha de worker isolado sem parar outros handlers, recuperação e impacto no SLA mensurados; expectativa depende da topologia.
AC11: T1/T2/T3 com orçamento e coleta equivalentes; apresentar throughput total/por lane, p95/p99, CPU, RSS e falhas. Topologia vencedora atende integridade/SLA antes de comparar custo.
AC12: autoscaler responde em até 2 ciclos de avaliação + tempo de startup observado; converge quando demanda sustentável e capacidade disponível, respeitando cooldown/histerese; sem flapping (definir limite inicial de 2 inversões em 5 min após estabilização). De zero a um explícito; scale-in com drenagem graciosa. Se saturar, reportar condição, não afirmar convergência.
AC13: cada conclusão classificada como medição local, hipótese ou extrapolação AWS.
AC14: seis tempos e unidades conforme seção 9, com amostras/quantis por lane/handler quando aplicável.
AC15: série por minuto sem buracos, incluindo zeros, throughput de entrada e saída, backlog e recurso.
AC16: teste negativo e redrive verificam estados finais e ausência de efeito duplicado.
AC18: um único serviço Motor e catálogo; teste de contrato comprova que payloads equivalentes elegíveis em ambas as lanes recebem a mesma classificação e versão, sem duplicar regras; réplicas do mesmo serviço permitidas.
AC19: reportar goodput global e por lane/handler/estágio, tempo total dos 100k e 300k eventos, picos de 1s e séries de 60s; conciliar contagens por event_id e identificar gargalo. AC20: executar S11 e validar 750 eventos/s nominais com SLA online e backlog estável; medir 700 e 1.000/s sem exigir busca de saturação; reportar custo por milhão e capacidade por topologia. AC21: estimativa incremental AWS com RDS existente excluído do custo fixo, deltas de banco explicitados, premissas e preços versionados; apresentar custo por milhão, por rodada e mês, nos patamares 700/750/1.000 eventos/s.
AC17: gates de recursos e de corretude concluídos antes de carga plena; falha registrada, sem relaxar AC silenciosamente.

## 9. Métricas

| Métrica | Definição |
|---|---|
| run_total_s | t0 de liberação/início de geração até último estado terminal |
| batch_drain_s | t0 liberação batch até último terminal; adicional pós-último enqueue |
| online_e2e_ms | chegada agendada/real do cliente até terminal; registrar ambas para detectar atraso do gerador |
| batch_e2e_ms | disponibilidade no arquivo em t0 até terminal |
| process_ms | início de consumo worker até commit terminal; registrar tentativa e duração total separadamente |
| ingest_ms | aceite de entrada até publicação confirmada na fila de tratamento |

Decompor e2e em ingresso, espera motor, classificação, espera outbox, espera worker, execução/pool/commit e retry; relógios sincronizados no host e relógio monotônico para durações locais. Per-record timestamps sem sobrescrever o primeiro aceite em retries. Medir resultado no cliente por ID ou timestamp terminal persistido; reconciliar gerador e aplicação. Quantis por registro e por janela de chegada, nunca média de p95. run_total e batch_drain são uma amostra por rodada; não reportar p99 como se fossem milhares de amostras. Histograma com buckets adequados ao SLA e evidência bruta compactada; evitar labels event_id/run_id de alta cardinalidade em métricas permanentes. Métricas por handler/lane e counters de sucesso/rejeição/retry/DLQ. Prometheus/cAdvisor ou fallback uniforme, mesma instrumentação entre topologias.

Warmup separado do cenário e restaurado; cold start do batch mede desde o t0, não descartado arbitrariamente. Registrar interferências, invalidar rodada apenas por critério pré-definido (ex.: workload externo identificado), preservar evidência. Randomizar ordem de topologias; mesma seed e mesmo dataset inicial. Evidências em docs/evidencias/<run-id>/, CSVs compactados, logs, configuração, versões de imagem e commit, recursos e manifesto. Git mantém relatórios e manifests; dados volumosos em artefatos externos locais, com hash.

Métricas adicionais obrigatórias: accepted_unique_total, classified_unique_total, routed_unique_total, treated_unique_total, committed_success_unique_total, expected_rejected_total, terminal_unique_total, duplicate_attempts_total, retry_attempts_total; dimensões lane/handler quando conhecidas. Contar sucesso lógico apenas após efeito durável, derivar totais exatos pela reconciliação; counters de telemetria podem sofrer reset e não substituem manifesto. Reportar taxa de mensagens/envelopes e eventos separadamente, bytes/s, tamanho de envelope, filas visíveis/inflight, outbox pendente e backlog lógico por estágio. Calcular taxas por delta de contador / tempo de janela; goodput médio global = total de sucessos únicos / duração total. Relatório por cenário e topologia inclui CPU-segundos, memória provisionada e RSS, task-segundos, operações SQS e bytes, I/O PostgreSQL, logs e rede. Não confundir pico de saída momentâneo com capacidade sustentável.

## 10. Autoscaling, recursos e fidelidade

backlog por task = mensagens visíveis / tasks running; alvo = orçamento de espera / tempo médio de processamento de envelope por task efetiva, ajustado à concorrência, tamanho e perfil de envelope. Para tamanhos heterogêneos medir registros/segundo e backlog de registros/idade como complemento. Escala de T2/T1 acoplada a filas: usar demanda por lane/handler e limite dominante ponderado pela capacidade, sem afirmar escala independente. T3 escala cada fila separadamente. Online mínimo 1 por unidade ativa; batch pode ir a zero se teste comprovar wake-up. Cooldown, max replicas e orçamento global de CPU/RAM/DB. Não usar docker socket sem explicitar privilégio; autoscaler CLI local com allowlist dos serviços.

F0 checa Compose v2, arquitetura de host/imagens, compatibilidade SQS/S3 e capacidades reais de emulador: DLQ/redrive, visibilidade, renew, delete, falha parcial, métricas aproximadas. Pin tags/digests, não latest. Não alegar equivalência de ESM real. Docker simula política e semântica observada; AWS exige validação própria futura.

Host informado 8 vCPU/7,5 GB e ~2,9 GB livres (não verificado nesta revisão). Limites v5 T2 somam 2.432 MiB; T3 com 10 workers sem Prometheus somaria 3.040 MiB, não 2,64 GB. Com 9 workers, motor único, gerador e relay o orçamento continua apertado; recalcular por perfil. F0 medir RSS real e limite GC .NET, process count, Docker overhead, memória disponível, swap e CPU. Reservar margem para gateway e SO; não desabilitar Prometheus só em T3. Se necessário coletar docker stats e métricas de aplicação uniformemente, usar host maior ou executar cenário reduzido rotulado; evitar OOM deliberado do host. mem_limit e memswap_limit iguais quando suportado; registrar cgroups, arquitetura e limites efetivos.

### 10.1 Custo incremental da solução AWS

Premissa obrigatória: RDS de destino já existe e permanece compartilhado. Custo fixo atual de instância, storage já alocado e Multi-AZ existente excluído do custo incremental. Não provisionar novo RDS como requisito. Medir impacto em CPU, conexões, locks, IOPS, throughput, WAL, storage (incluindo inbox/outbox, índices e retenção), backups e latência das cargas existentes; simular concorrência do workload já presente quando perfil disponível. Sem baseline de produção, marcar capacidade disponível e delta de custo como não validados. Se houver necessidade de ampliar classe/storage/IOPS/throughput/backup, contabilizar somente diferença de preço versus baseline. Não presumir cobrança por cada I/O em RDS PostgreSQL gp3; usar modalidade efetiva. Distinguir consumo de capacidade existente (custo marginal de infraestrutura pode ser zero) de impacto técnico e custo de oportunidade.

Medir localmente consumo e contagens; estimar custo AWS, não faturamento real. Registrar região, arquitetura, preços oficiais datados, moeda, dias de operação (cenário 30 dias = 309M eventos/mês, dos quais 300M batch e 9M online), perfil real de picos, horas ociosas, escala mínima e máxima, retries, retenção e descontos separadamente. Baseline on-demand sem descontos; usar região real a confirmar, não inventar preço.

| Item | Método de cálculo |
|---|---|
| ECS/Fargate (workers e motor se ECS) | task-segundos × vCPU/memória provisionadas × preços unitários, mínimos de cobrança, storage adicional; incluir capacidade online ociosa |
| Lambda (motor/API se Lambda) | requests e GB-segundos, provisioned concurrency se escolhida; não cobrar ECS pelo mesmo componente |
| API Gateway ou ingresso | requests e transferência, conforme arquitetura |
| SQS | send/receive/delete/change visibility, retries, redrive, empty polling e chunks faturáveis de 64 KiB conforme operação; ambas etapas |
| S3 | armazenamento, requests e transferência incrementais |
| Observabilidade | ingestão/retenção de logs, métricas/traces/alarms adicionais, inclusive custos comerciais se aplicável |
| Rede | NAT, endpoints privados, tráfego cross-AZ/região quando aplicável, somente deltas |
| RDS existente | custo fixo incremental zero; delta de classe, storage, IOPS/throughput e backup se necessário |

Custo incremental = soma dos novos serviços + deltas de serviços existentes. Custo por milhão = custo incremental do período / eventos únicos corretamente concluídos no período × 1M. Reportar custo variável por rodada, custo fixo ocioso mensal e custo mensal total sem dupla contagem. Comparar T1/T2/T3 em três perfis: mínimo que atende SLA, nominal 750/s e capacidade desejável 1.000/s; incluir eventos/s por dólar/hora e custo por milhão. Só comparar candidatos que atendem corretude e SLA. Separar extrapolação local de cenário AWS validado; converter consumo local em sizing de recursos provisionados, não multiplicar CPU observada diretamente por tarifa.

Referências: https://aws.amazon.com/rds/pricing/ ; https://docs.aws.amazon.com/AmazonRDS/latest/UserGuide/User_DBInstanceBilling.html ; https://aws.amazon.com/fargate/pricing/ ; https://aws.amazon.com/sqs/pricing/ ; https://calculator.aws/ . Capturar preços e premissas na execução. Sem credenciais ou região/configuração do RDS, não emitir valor monetário fictício.

## 11. Fases e gates

F0 — 0,5–1 dia: Compose, imagens pinadas, orçamento de recursos, testes de contrato do emulador, observabilidade uniforme, fixture/oráculo e smoke.
F1 — 1 dia: benchmark COPY+merge vs insert em lote para 10k/100k/300k, incluindo inbox/outbox, índices, WAL, transações concorrentes e leituras de referência. Gate: capacidade do banco compatível com alvo batch e online (750 eventos/s totais nominais e 1.000/s desejáveis, incluindo overhead); calibrar por custo de cada handler, não comparar só inserts/s. Se falhar, corrigir escrita/sizing antes de F2.
F2 — 1–2 dias: entrada, motor único com polling independente e reservas internas, catálogo, decision/outbox, fan-out e testes de paridade de regras.
F3 — 2 dias: handlers, inbox, persistência, snapshots, falhas determinísticas e reconciliação; S0/S1 antes de S3.
F4 — 1–2 dias: prioridade, S5/S9/S10/S11, autoscaler, recursos.
F5 — 1–2 dias: carga primária, confirmação de capacidade nominal, regressões, repetições, custo nos patamares de capacidade, evidências, relatório PASS/FAIL/NOT RUN por AC e sizing AWS marcado.
Estimativa revisada: 5–8 dias úteis de trabalho, dependente do gate de host e tempo de execução. Não há garantia de prazo sem medir.

Repo: docker-compose.yml; src/{Api,Motor,Workers,Loader,Shared}; config/treatments; sql; scripts/{generate_batch,load_online,autoscaler,run_scenario,collect,report}; observability; tests/{unit,integration,contract,faults}; docs/{metodologia,resultados,sizing-aws,evidencias}. ADRs/runbooks podem ser versionados em docs ou issues. Sem credenciais reais; nenhuma criação de repo nesta revisão.

## 12. Referências oficiais verificadas

- ECS backlog por task: https://docs.aws.amazon.com/AmazonECS/latest/developerguide/service-autoscaling-queue.html
- ECS target tracking: https://docs.aws.amazon.com/AmazonECS/latest/developerguide/target-tracking-create-policy.html
- Lambda SQS error handling: https://docs.aws.amazon.com/lambda/latest/dg/services-sqs-errorhandling.html
- Lambda SQS configuration: https://docs.aws.amazon.com/lambda/latest/dg/services-sqs-configure.html
- SQS SendMessageBatch e limites: https://docs.aws.amazon.com/cli/latest/reference/sqs/send-message-batch.html

## 13. Decisões propostas para validação com o negócio

SLA 300 ms/1 s, janela de 4h, semântica de latest-revision, destino de rejeições, janela e atribuição temporal de agregação, replays intencionais e retenção ainda são premissas a confirmar. A POC pode ser iniciada com fixtures sintéticas explícitas, mas não deve promover essas premissas a contratos de produção sem aprovação. Priorizar validação de corretude e reservar a escolha definitiva T1/T2/T3 para depois das medições.
