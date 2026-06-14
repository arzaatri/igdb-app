.PHONY: up down clean logs

# Start the entire stack
up:
	docker compose up --build -d
	@echo "Dagster UI: http://localhost:3000"
	@echo "MinIO UI: http://localhost:9001"

# Stop everything
down:
	docker compose down

# View logs for the Dagster container
logs:
	docker compose logs -f dagster

# Wipe data and containers (Reset everything)
clean:
	docker compose down -v
	rm -rf minio_data/*

test:
	python3 scripts/smoke_test.py