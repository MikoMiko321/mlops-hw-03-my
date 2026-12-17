CONFIG ?= baseline
CONCURRENCY ?= 4
USER_ID ?= alice
PY := python3
.PHONY: up health seed models model-server test gate eval load down clean cli demo
up:
	CONFIG=$(CONFIG) $(PY) tools/setup.py up
health:
	$(PY) -m nimbus.cli health
seed:
	$(PY) -m tools.run seed
models:
	sh tools/models.sh pull
model-server:
	sh tools/models.sh serve
test:
	$(PY) tools/validate_data.py
	$(PY) -m unittest discover -s tests -v
gate:
	$(PY) -m tools.run gate
eval:
	$(PY) -m tools.run eval --config $(CONFIG)
load:
	$(PY) -m tools.run load --config $(CONFIG) --concurrency $(CONCURRENCY)
cli:
	$(PY) -m nimbus.cli --user $(USER_ID) $(ARGS)
demo:
	$(PY) -m tools.run rollback
down:
	$(PY) tools/setup.py down
clean:
	$(PY) tools/setup.py clean
