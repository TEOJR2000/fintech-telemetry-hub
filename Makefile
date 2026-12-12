.PHONY: up down logs test

up:
	docker compose up --build

down:
	docker compose down -v

logs:
	docker compose logs -f producer flink-job

test:
	python -m unittest discover -s tests -p "test_pipeline.py" -v
