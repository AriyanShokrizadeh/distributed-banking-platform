BASH ?= bash
PYTHON  ?= python
COMPOSE ?= docker compose

PIP     := $(PYTHON) -m pip
SCRIPTS := $(PYTHON) -m scripts
PYTEST  := $(PYTHON) -m pytest
RUFF    := $(PYTHON) -m ruff
BLACK   := $(PYTHON) -m black
ISORT   := $(PYTHON) -m isort
PYRIGHT := $(PYTHON) -m pyright

.DEFAULT_GOAL := help

.PHONY: help install preflight \
        up down ps logs \
        unit test lint format check integration \
        k8s a2 a3 a3-check a3-list a3-pause \
        bonus-check bonus-help

help:
	@echo "Setup:      install preflight"
	@echo "Docker:     up down ps logs"
	@echo "Quality:    test lint format check integration"
	@echo "Assignment: a2 k8s a3 a3-check a3-list a3-pause"
	@echo "Bonus:      bonus-check bonus-help"

# Setup
install:
	$(PIP) install -r requirements-dev.txt

preflight:
	$(SCRIPTS) preflight

# Docker
up: preflight
	$(COMPOSE) up -d --build

down ps:
	$(COMPOSE) $@

logs:
	$(COMPOSE) logs -f

# Quality
unit: test

test:
	$(PYTEST) -q

lint:
	$(RUFF) check .
	$(ISORT) --check-only .
	$(BLACK) --check .
	$(PYRIGHT)

format:
	$(RUFF) check --fix .
	$(ISORT) .
	$(BLACK) .

check: lint test

# Assignments
a2 a3:
	$(SCRIPTS) $@

k8s: preflight
	$(BASH) k8s/start.sh

integration a3-check:
	$(SCRIPTS) check

a3-list:
	$(SCRIPTS) a3 --list

a3-pause:
	$(SCRIPTS) a3 --pause

# Bonus
bonus-check:
	$(SCRIPTS) bonus check

bonus-help:
	$(SCRIPTS) bonus --help
