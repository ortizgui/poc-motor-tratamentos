# scripts

| Script | Fase | O que faz |
|---|---|---|
| `setup_queues.py` | F0 | cria as 22 filas (2 ingest + 9 tratamento + 11 DLQ) a partir do catálogo |
| `capacity_math.py` | F0 | aritmética de capacidade do plano (rodar antes de calibrar qualquer coisa) |
| `generate_batch.py` | F2/F3 | gera parquet determinístico (seed) e libera os envelopes em t0 |
| `load_online.py` | F2/F3 | gerador **open-loop** com rampa e *scheduled arrival* (detecta atraso do gerador) |
| `autoscaler.py` | F4 | política de backlog por task sobre o runtime local, com allowlist |
| `run_scenario.py` | F4 | orquestra um cenário: reset → carga → drenagem → coleta → reconciliação |
| `collect.py` | F4 | exporta `/metrics`, `docker stats`, `pg_stat_*` para CSV |
| `report.py` | F5 | gera o relatório por cenário/topologia e a tabela de ACs |

Regra: nenhum script grava número no relatório sem deixar a evidência bruta em
`docs/evidencias/<run-id>/`.
