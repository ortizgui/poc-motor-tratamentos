# Testes de integração

- `test_motor_e2e.py` — publica envelopes em `ingest.batch`, espera o motor classificar e valida
  AC1 (nenhum registro perdido), o fan-out por handler e o dreno do outbox.
  Requer motor rodando e filas criadas.

Rodar dentro da rede do compose:

```bash
. scripts/lib.sh && mt_run "python tests/integration/test_motor_e2e.py --envelopes 20 --records 50"
```
