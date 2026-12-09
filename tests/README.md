# tests

| Pasta | O que cobre |
|---|---|
| `unit/` | avaliação de regras, validação de catálogo, aritmética de envelope |
| `integration/` | fluxo completo com 1k eventos contra postgres + ministack |
| `contract/` | AC1/AC4/AC18: reconciliação por `event_id`, paridade de classificação entre lanes, contrato negativo (`aggregate_window` online) |
| `faults/` | S7: duplicata, falha antes/depois do commit, poison message, redrive, evento com payload divergente |

Testes de corretude são pequenos e determinísticos (seed fixa). Carga plena não roda em CI.
