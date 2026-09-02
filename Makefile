.PHONY: build run worker example bench docker clean

PYTHON ?= $(shell if [ -x .venv/bin/python ]; then echo .venv/bin/python; else echo python3; fi)
PYBIND_DIR := $(shell $(PYTHON) -m pybind11 --cmakedir 2>/dev/null)

build:
	cmake -B build-rel -G Ninja -DCMAKE_BUILD_TYPE=Release -Dpybind11_DIR="$(PYBIND_DIR)"
	cmake --build build-rel

run: build
	PYTHONPATH=python:. $(PYTHON) -m uvicorn server.app:app --host 0.0.0.0 --port 8000

worker: build
	PYTHONPATH=python:. $(PYTHON) -m server.stream_worker

example: build
	PYTHONPATH=python $(PYTHON) examples/tick_analytics.py

bench: build
	PYTHONPATH=python $(PYTHON) bench/run_bench.py --rows 10000000 --sqlite

docker:
	docker compose up --build

clean:
	rm -rf build-rel python/chronovec/*.so data/
