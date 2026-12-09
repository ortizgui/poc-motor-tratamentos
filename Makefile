COMPOSE = docker compose
APP = docker compose -f docker-compose.yml -f docker-compose.app.yml

.PHONY: help up down up-obs queues psql reset capacity logs

help:
	@grep -E '^[a-z-]+:.*?##' $(MAKEFILE_LIST) | sed 's/:.*##/\t/'

up: ## infra (postgres + ministack)
	$(COMPOSE) up -d postgres ministack

up-obs: ## infra + observabilidade
	$(COMPOSE) --profile obs up -d

down: ## derruba tudo (mantém volumes)
	$(COMPOSE) down

down-hard: ## derruba tudo e apaga volumes
	$(COMPOSE) down -v

queues: ## cria as 22 filas no emulador
	$(COMPOSE) run --rm --entrypoint python scripts/setup_queues.py

psql: ## shell no postgres
	$(COMPOSE) exec postgres psql -U $${POSTGRES_USER:-motor} -d $${POSTGRES_DB:-motor}

reset: ## limpa dados de rodada (não apaga catálogo)
	$(COMPOSE) exec postgres psql -U $${POSTGRES_USER:-motor} -d $${POSTGRES_DB:-motor} \
		-c "TRUNCATE decision, outbox, inbox, treatment_result, record_error, aggregate_contribution, aggregate_result, ingest_run, treatment_run CASCADE"

capacity: ## aritmética de capacidade
	python3 scripts/capacity_math.py --scenario all

logs: ## logs de todos os serviços de aplicação
	$(APP) logs -f --tail=100
