.PHONY: install samples test e2e run docker-build docker-up docker-down verify clean

PY ?= python3
VENV ?= .venv
BIN := $(VENV)/bin

install:
	$(PY) -m venv $(VENV)
	$(BIN)/pip install -r requirements.txt pytest requests pyyaml

samples:
	$(BIN)/python samples/make_samples.py

test:
	$(BIN)/python -m pytest

# Real gunicorn HTTP trial: restore + missing-volume retry (add SIZE_MIB=300
# to also run the 300 MiB memory check; default includes the 300 MiB check).
verify:
	$(BIN)/python scripts/verify_e2e.py --size-mib $(or $(SIZE_MIB),300)

run:
	DATA_DIR=./data $(BIN)/gunicorn --workers 1 --threads 4 \
		--worker-class gthread --bind 127.0.0.1:8000 --timeout 1800 wsgi:app

docker-build:
	docker compose build

docker-up:
	docker compose up -d

docker-down:
	docker compose down

clean:
	rm -rf .pytest_cache **/__pycache__ data warc-e2e-*
