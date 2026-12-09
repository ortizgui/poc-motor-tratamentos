# ADRs e runbooks

Convenção: **ADR e runbook vivem como issue com label**, não como markdown solto.
Um `.md` duplicado envelhece, não tem estado nem discussão, e passa a mentir.

- ADR: labels `adr` + `adr/arquitetura` | `adr/seguranca` | `adr/negocio`.
  Título `ADR-NNN: <curto>`. Status pelo estado da issue (open = vigente, closed = substituída).
- Runbook: labels `runbook` + `runbook/infra`. Executa; referencia o ADR que motiva.

## Índice

| Issue | Título | Labels |
|---|---|---|
| [#1](https://github.com/ortizgui/motor-tratamentos/issues/1) | ADR-001: Topologia de execução — uma imagem, N serviços por handler × lane | `adr`, `adr/arquitetura` |
| [#2](https://github.com/ortizgui/motor-tratamentos/issues/2) | ADR-002: Escrita no Postgres — COPY para staging + merge, e o custo real em WAL | `adr`, `adr/arquitetura` |
| [#3](https://github.com/ortizgui/motor-tratamentos/issues/3) | ADR-003: Prioridade online × batch — capacidade dedicada, não peso de polling | `adr`, `adr/arquitetura` |
| [#4](https://github.com/ortizgui/motor-tratamentos/issues/4) | Runbook: subir a stack local da POC e rodar os testes | `runbook`, `runbook/infra` |

## Exceção consciente

`docs/metodologia.md`, `docs/runbook-local.md` e este índice continuam como markdown **de
desenvolvimento**: descrevem o ambiente da POC e as regras de medição, não um procedimento
operacional de produção. O runbook operacional (#4) é a fonte para "como subir e verificar".
