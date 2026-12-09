PYTHON ?= python

.PHONY: install run test lint check

install:
	$(PYTHON) -m pip install -r requirements.txt

run:
	$(PYTHON) -m src.main

test:
	$(PYTHON) -m pytest tests/ -v

lint:
	$(PYTHON) -m ruff check .

check: lint test