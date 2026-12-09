# Relatório final — POC Motor de Tratamentos

Gerado por `scripts/build_report.py` a partir dos JSON em `docs/evidencias/`.
Cada linha corresponde a uma execução real. Nada é estimado.

## 1. Resumo

- **Vazão medida**: 6774 registros/s (97.000 registros em 14.3 s). zero pendência.
- **SLA com o sistema livre**: p95 online 243 ms (S0, 300 registros em rampa).
- **SLA sob saturação de lote: NÃO cumprido.** p95 online entre 2152 e 5532 ms (rodadas: 5532, 2152 ms) contra alvo de 300 ms.
- **A reserva de concorrência no motor é necessária**: sem ela o p95 sob saturação vai a 3737 ms.
- **Compute separado por lane (T3) não resolve**: 908 ms contra 5532 ms do T2.
- **Causa raiz**: 83.1% das amostras do Postgres tinham backend esperando lock/LWLock/IPC, dominadas por `LWLock/WALWrite` — o gargalo é WAL, não admissão.
- **Idempotência e reconciliação comprovadas**: replay do lote não altera contagem, soma nem agregado.

## 2. Cenários executados

| cenário | reconciliado | lote concluído | lote rec/s | p95 online sob saturação | p95 online (janela) |
|---|---|---|---|---|---|
| S0 — 9.700 + 300 (rampa 180 s) | 10000/10000 | 2.0 s | 4778 | 351 ms (n=2) | 243 ms |
| S1 — 97.000 lote | 97000/97000 | 14.3 s | 6774 | — | 0 ms |
| S3 — 97.000 + 3.000 (rampa 240 s) | 100000/100000 | 16.4 s | 5904 | 1098 ms (n=113) | 262 ms |
| S3D — 200.000 + 3.000 (rampa 60 s) | 203000/203000 | 58.9 s | 3397 | 5532 ms (n=2025) | 4850 ms |
| S3D (2ª rodada, com amostragem de banco) | 203000/203000 | 47.6 s | 4205 | 2152 ms (n=1499) | 1386 ms |

`sob saturação` = registros online enviados **antes** do último commit do lote — a única janela em
que online e batch disputam recurso. Em S1/S3 o lote esvazia em ~15 s, então a rampa longa mede,
na maior parte do tempo, um sistema ocioso. Foi por isso que S3D existe.

## 3. Prioridade e topologia

| configuração | p95 online sob saturação | rodadas |
|---|---|---|
| T2 — 5 processos, reserva 4/2 no motor | 962 ms · 1119 ms · 2152 ms · 5532 ms (mediana 1636 ms) | 4 |
| S5 — mesmo T2, motor sem reserva (1/5) | 3737 ms | 1 |
| T3 — workers dedicados por lane | 908 ms | 1 |

**Rigor**: o T2 em S3D foi executado **4 vezes** — p95 sob saturação de 962, 1119, 2152, 5532 ms (mediana 1636 ms). S5 e T3 têm **n=1** e não há repetição: a direção é consistente (reserva ajuda, T3 ajuda pouco,
nada chega a 300 ms), mas a magnitude de S5/T3 não é conclusiva com essa amostra.


T1 (um processo com todos os handlers) **não foi executado**: exigia parar os 5 workers,
operação que depende de consentimento e o ambiente reiniciou no meio da rodada. Não há número de T1
aqui, e não vou estimar um.

## 4. Diagnóstico do gargalo

`scripts/sample_db.py` coletou 65 amostras (1/s) durante o S3D.
Em **83.1%** delas havia backend esperando lock/LWLock/IPC.

| espera | ocorrências |
|---|---|
| `LWLock/WALWrite` | 457 |
| `CPU/running` | 65 |
| `IO/WALSync` | 46 |
| `LWLock/WALInsert` | 19 |
| `LWLock/BufferContent` | 14 |
| `IO/WALInitSync` | 10 |
| `Client/ClientRead` | 8 |

`LWLock/WALWrite` no topo confirma o que o gate F1 já tinha medido: **~2,4 KB de WAL por
registro**. O conjunto `record` + `inbox` + `outbox` + `treatment_result` gera WAL suficiente
para serializar a escrita quando lote e online competem. Reservar CPU não protege o SLA porque
o recurso disputado é o log transacional.

## 5. Recomendação para produção (AWS)

1. Manter a reserva de concorrência no motor — barata e melhora o p95 sob saturação.
2. Separar o caminho online no banco: pool dedicado e `statement_timeout` curto; se o SLA for
   contratual, instância própria (não mais tasks) para o online.
3. Admissão controlada no batch por handler: o lote não tem prazo por registro e pode ceder.
4. Reduzir WAL: revisar `outbox` (relay já publica; avaliar agregação) e `aggregate_result`
   como upsert por linha — ponto natural de contenção por janela.
5. Não promover T3 como padrão sem medir com o banco isolado: no experimento, o ganho foi de ~20%
   sobre T2, longe do necessário.

## 6. O que este relatório NÃO prova

- Nada sobre AWS real: SQS/ECS/RDS, cold start, IAM, HA, Spot, VPC/AZ.
- Latências absolutas do emulador local não são transferíveis para serviços gerenciados.
- Autoscaler (AC12) não foi implementado; não há resultado de convergência.
- Hot-reload de catálogo (AC7) não foi exercitado com mudança real de versão.
- T1 não medido; T3 e S5 rodaram uma vez cada (n=1 por configuração).
- Custos em `docs/sizing-aws.md` são premissas auditáveis, não fatura.
