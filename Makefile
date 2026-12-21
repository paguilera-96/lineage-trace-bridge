.PHONY: test lint demo sim up
test:
	python -m pytest -q
lint:
	ruff check .
demo:
	PYTHONPATH=src python examples/incident_replay.py
sim:
	PYTHONPATH=src python examples/sampling_simulation.py
up:
	docker compose up -d
