# Metodologia de medição

Regras que valem para todos os cenários.

## Relógios

- Durações sempre em **relógio monotônico**; timestamps de parede só para correlação.
- `online_e2e_ms` usa a **chegada agendada do gerador** E a chegada real — a diferença detecta
  atraso do próprio gerador (coordinated omission). Se o gerador atrasar, a rodada é inválida.
- O primeiro `accepted_at` de um registro **não é sobrescrito** em retry.

## Decomposição do e2e

`ingresso → espera motor → classificação → espera outbox → espera worker → execução/pool/commit → retry`

Cada etapa com histograma próprio. Sem isso, "lentidão" vira adjetivo.

## Amostragem

- `run_total_s` e `batch_drain_s` são **1 amostra por rodada** — reportar valor, não p99.
- p95/p99 por **registro** e por **janela de chegada** (30 s no online); nunca média de p95.
- 3 rodadas independentes nos cenários decisivos (S3, S9, S11 nominal): valor por rodada, mediana e
  amplitude. IC95 só com método e unidade amostral explícitos; 3 rodadas não provam robustez.
- Warmup separado do cenário e restaurado antes da medição; cold start do batch medido desde t0.
- Invalidar rodada apenas por critério pré-definido (ex.: workload externo identificado), sempre
  preservando a evidência e registrando o motivo.

## Contagem

- A verdade vem do **manifesto de `event_id`** e da reconciliação:
  `aceitos = committed + rejected + unrouted + DLQ` (terminais, mutuamente exclusivos).
- Counters de telemetria podem resetar; não substituem o manifesto.
- Mensagens/envelopes e **eventos** são contados separadamente.
- `goodput = eventos únicos concluídos / duração`.

## Equidade entre topologias

Mesmo orçamento de CPU/memória, mesma configuração de banco, mesma seed, mesmo dataset, mesma
instrumentação. Uma segunda comparação "com sizing independente" é opcional e vai em seção separada —
nunca misturada com a comparação de orçamento equivalente.

## Evidência

`docs/evidencias/<run-id>/`: CSVs compactados, logs, `/metrics`, `docker stats`, configuração,
versões de imagem, commit, manifesto da carga e o resultado da reconciliação. Relatório gerado por
script. Dados volumosos ficam fora do git, com hash registrado.
