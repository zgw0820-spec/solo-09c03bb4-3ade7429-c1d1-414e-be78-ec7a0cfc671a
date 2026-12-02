.PHONY: venv install samples test-scheduler test-handoff e2e run compose-up compose-down check

PY ?= python3
VENV ?= .venv
PYBIN := $(VENV)/bin/python

venv:
	$(PY) -m venv --without-pip $(VENV) || true
	curl -sSL https://bootstrap.pypa.io/get-pip.py -o /tmp/get-pip.py
	$(PYBIN) -I /tmp/get-pip.py -q
	$(PYBIN) -m pip install -r requirements.txt

install:
	$(PYBIN) -m pip install -r requirements.txt

samples:
	$(PYBIN) scripts/make_samples.py

check:
	$(PYBIN) -m py_compile app/*.py scripts/*.py tests/*.py

test-scheduler:
	$(PYBIN) tests/test_fair_scheduler.py

test-handoff:
	$(PYBIN) tests/test_handoff.py

run:
	$(PYBIN) -m app.server

e2e:
	$(PYBIN) scripts/e2e_check.py $(BASE_URL)

compose-up:
	docker compose up --build -d

compose-down:
	docker compose down
