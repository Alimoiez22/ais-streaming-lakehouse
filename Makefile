# AIS streaming lakehouse: Flink vs Spark Structured Streaming on late AIS data.
# Everything heavy runs in Docker Compose; the runner itself runs on the host with uv.
.PHONY: help setup lint test fixture demo data experiment rate failure results truth clean-lake down

help:
	@echo "make setup       build the images and the Python environment"
	@echo "make test        lint, type check and unit tests (no Docker needed)"
	@echo "make demo        both engines on the synthetic fixture, checked against the truth"
	@echo "make data        cut the 2-hour slice from the DMA file and build the recorded streams"
	@echo "make experiment  main matrix: engine x disorder x watermark delay x 3 repetitions"
	@echo "make rate        input-rate runs;   make failure   kill-and-recover runs"
	@echo "make results     aggregate all runs into CSV, summary.md and figures"

setup:
	uv sync --locked
	docker compose --profile flink --profile spark build
	uv run aisbench check-fairness

lint:
	uv run ruff check .
	uv run mypy src

test: lint
	uv run pytest -q

fixture:
	uv run aisbench fixture

demo: fixture
	uv run aisbench run --set smoke --reps 1 --redo
	uv run aisbench aggregate

data:
	docker compose up -d --wait kafka tools
	docker compose exec -T tools aisbench prepare --csv /input/aisdk-2026-10-26.csv --out /data/slice.parquet
	docker compose exec -T tools aisbench stream --slice /data/slice.parquet --out-dir /data/streams

experiment:
	uv run aisbench run --set main

rate:
	uv run aisbench run --set rate

failure:
	uv run aisbench run --set failure

results:
	uv run aisbench aggregate
	uv run aisbench figures

down:
	docker compose --profile flink --profile spark down
