# Runbook — ambiente local (Docker aninhado)

Vale para **este** host: daemon Docker remoto/aninhado, sem bind mount do repo e sem porta
publicada alcançável. Cada item abaixo foi descoberto rodando, não lido em documentação.

## Pré-requisitos

- Docker com plugin Compose v2+ (`docker compose version`).
  Aqui o plugin não existia: instalado em `~/.docker/cli-plugins/docker-compose` (31 MB, aarch64).
- `.env` a partir de `.env.example` (`cp .env.example .env`). `.env` nunca é versionado.

## Subir a infra

```bash
make up           # postgres + ministack
make db-init      # aplica sql/ (docker cp + psql) — ver "armadilhas"
make queues       # cria as 22 filas no emulador, de dentro da rede
```

## Subir o motor

```bash
docker compose -f docker-compose.yml -f docker-compose.app.yml build motor
docker compose -f docker-compose.yml -f docker-compose.app.yml up -d motor
docker logs mt-motor --tail 20
```

Esperado no log, nesta ordem: `catalogo carregado: version=1 tratamentos=5` →
`lane online: long polling ativo ... (catalogo v1)` → idem batch.

## Rodar os testes

```bash
. scripts/lib.sh
mt_run python tests/integration/test_motor_e2e.py --envelopes 20 --records 50   # AC1 + fan-out
mt_run python tests/integration/test_lane_parity.py                            # AC18
mt_run python scripts/smoke_emulator.py                                        # contrato do emulador
```

## Armadilhas deste ambiente (todas já contornadas no repo)

| Sintoma | Causa | Como o repo resolve |
|---|---|---|
| `ignoring /docker-entrypoint-initdb.d/*` e banco vazio | bind mount do repo **não atravessa** o daemon aninhado | `make db-init` copia `sql/` com `docker cp` e roda `psql` |
| `127.0.0.1:4566` / `:5432` fechados com o container "up" | porta publicada fica no namespace do daemon | scripts rodam **dentro** da rede (`tools`), DNS `ministack`/`postgres` |
| `/work` vazio no container `tools` | mesmo motivo do bind mount | `mt_sync` copia o repo com `docker cp` antes de cada execução |
| `Hosting failed to start: Format of the initialization string...` | Npgsql não aceita DSN em URI | `Program.cs` normaliza `postgresql://` → `Host=...;Username=...` |
| `NullReferenceException` em `ReceiveLoopAsync` | AWSSDK v4 devolve `null` em `ReceiveMessage` vazio | guarda `resp.Messages ?? []` |
| Só a lane online sobe | `AddHostedService` deduplica por tipo | registro via `AddSingleton<IHostedService>` |
| Backlog vira `unrouted` no restart | lane consumia antes do catálogo | lane espera `catalog.Version >= 0` |

## Depois de o ambiente reiniciar

O ministack guarda as filas **em memória**. Se o daemon/containers reiniciarem:

1. `make db-init` — schema é reaplicável (idempotente) e o Postgres mantém os dados no volume.
2. `make queues` — as 22 filas precisam ser recriadas.
3. **Recreie motor, api e workers** (`up -d --force-recreate ...`). O motor e os workers resolvem a
   URL da fila **uma vez, no start**: se subiram antes das filas existirem, o consumer registra
   "lane ignorada" e nunca volta a consumir. Não há re-descoberta automática.

Sintoma clássico: containers `Up`, filas com backlog, `treatment_result` sem crescer.

## Limpeza

```bash
make down         # mantém volumes
make down-hard    # apaga volumes (schema recriado no next up + db-init)
```

## Coleta de métricas

- Aplicação: `http://motor:9464/metrics` (de dentro da rede) ou `docker exec mt-tools ...`.
- Containers: `docker stats --no-stream` — cAdvisor/Prometheus via `--profile obs`
  (só com folga de memória; o host tem ~2,6 GB disponíveis).
