.PHONY: up down reset ps logs flink api simulator postgres submit

up:
	docker compose up --build -d

ps:
	docker compose ps

logs:
	docker compose logs -f

flink:
	docker compose logs -f flink-jobmanager flink-taskmanager flink-submit

api:
	docker compose logs -f api

simulator:
	docker compose logs -f simulator

postgres:
	docker compose exec postgres psql -U flink -d charge_monitor

submit:
	docker compose up --build flink-submit

down:
	docker compose down

reset:
	docker compose down -v
