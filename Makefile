setup:
	python -m pip install -r requirements.txt
download:
	bash scripts/download_data.sh
etl:
	python -m pipeline.etl
validate:
	python -m pipeline.validate
index:
	python -m pipeline.index
pipeline:
	python -m pipeline.pipeline_dag
up:
	docker compose up -d --build
down:
	docker compose down
test:
	python -m pytest -q
demo:
	bash tests/demo_queries.sh
stream:
	docker compose --profile streaming up -d qdrant kafka
	docker compose --profile streaming build api
	consumer_id=$$(docker compose --profile streaming run -d --rm --no-deps api python -m pipeline.stream_consumer); trap 'docker stop "$$consumer_id" >/dev/null 2>&1 || true' EXIT INT TERM; docker compose --profile streaming run --rm --no-deps api python -m pipeline.stream_producer
dashboard:
	python -m uvicorn app.main:app --reload
all: setup download etl validate index up
