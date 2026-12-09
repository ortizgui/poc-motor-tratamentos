# Sizing e custo AWS (estimativa)

> **Status:** não iniciado. Nada aqui é medição de AWS.

Premissas obrigatórias (v9 §10.1):

- O RDS PostgreSQL de destino **já existe**; instância, storage e Multi-AZ existentes **não** entram
  no custo incremental. Nenhum RDS novo é provisionado.
- O custo incremental = novos serviços + **delta** de serviços existentes (classe, storage, IOPS,
  backup), caso necessário.
- Sem região/configuração reais do RDS, **não emitir valor monetário**: registrar a lacuna.

Patamares a estimar: mínimo que atende SLA, nominal 750/s e desejável 1.000/s. Para cada um:
task-segundos, vCPU/memória provisionados, requisições SQS/S3, ingestão de logs, rede — e o
resultado em custo por milhão, por rodada e por mês (30 dias = 309M eventos: 300M batch + 9M online).

Fontes de preço (capturar na execução, com data): RDS, Fargate, SQS, calculator.aws.
