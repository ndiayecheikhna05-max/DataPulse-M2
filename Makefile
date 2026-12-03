.PHONY: up down verify test logs

up:
	docker compose up -d

down:
	docker compose down

verify:
	./verify.sh

test:
	pytest tests/ -v

logs:
	docker compose logs -f --tail=100
