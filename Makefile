# Kloud Kart history pipeline: every command runs inside the provided
# containers with their pinned limits (Spark 4 CPU / 6 GB, laptop 2 CPU / 2 GB).
#
#   make up                  start Jupyter + Spark
#   make generate-dev        2 % development copy  -> /home/jovyan/data/dev
#   make generate            full two-year history -> /home/jovyan/data/history
#   make rebuild             full rebuild of the curated tables + marts
#   make month M=2025-11     reprocess one month only
#   make maintain            compaction, snapshot expiry, orphan clean-up
#   make status              did the last run finish? what is published?
#   make test                unit tests (local Spark, synthetic rows)
#
# KK_ENV=dev DATA=dev make rebuild   builds the dev copy into dev_* namespaces.

SHELL := /bin/bash
COMPOSE := docker compose -p kloudkart --project-directory resources \
           -f resources/docker-compose.yml --env-file .env
DATA ?= history
KK_ENV ?= prod
PROFILE ?= tuned
M ?=
ARGS ?=
EXEC := $(COMPOSE) exec -T -e KK_DATA_ROOT=/home/jovyan/data/$(DATA) -e KK_ENV=$(KK_ENV) spark
SUBMIT := $(EXEC) spark-submit \
          --driver-java-options "-Dlog4j.configurationFile=/home/jovyan/work/conf/log4j2.properties" \
          --py-files /home/jovyan/work/dist/kloudkart.zip

.PHONY: layout-experiments skew-experiments scale-test rollback profile impact facts test-deps baseline-deps verify-month up down ps logs history-ui generate-dev generate package rebuild month \
        corrections maintain migrate status reconcile test baseline bench shell

up:
	$(COMPOSE) up -d
	$(COMPOSE) ps

down:
	$(COMPOSE) down

ps:
	$(COMPOSE) ps

history-ui:
	$(COMPOSE) --profile history up -d spark-history
	@echo "Spark history server: http://localhost:18080"

shell:
	$(COMPOSE) exec spark bash

generate-dev:
	$(COMPOSE) exec -T spark bash -c 'python /home/jovyan/tools/generate_history.py --cohort "$$COHORT" --out /home/jovyan/data/dev --scale 0.02'

generate:
	$(COMPOSE) exec -T spark bash -c 'python /home/jovyan/tools/generate_history.py --cohort "$$COHORT" --out /home/jovyan/data/history'

# The jobs import the kloudkart package; ship it to Spark as a zip so the
# Python workers see exactly the code the driver runs.
package:
	@mkdir -p dist && rm -f dist/kloudkart.zip && find kloudkart -name __pycache__ -prune -exec rm -rf {} + && python3 -m zipfile -c dist/kloudkart.zip kloudkart

rebuild: package
	$(SUBMIT) /home/jovyan/work/jobs/rebuild.py --profile $(PROFILE) $(ARGS)

month: package
	@test -n "$(M)" || (echo "usage: make month M=YYYY-MM" && exit 2)
	$(SUBMIT) /home/jovyan/work/jobs/reprocess_month.py --month $(M) --profile $(PROFILE) $(ARGS)

verify-month: package
	@test -n "$(M)" || (echo "usage: make verify-month M=YYYY-MM" && exit 2)
	$(SUBMIT) /home/jovyan/work/jobs/verify_month.py --month $(M) --profile $(PROFILE) $(ARGS)

maintain: package
	$(SUBMIT) /home/jovyan/work/jobs/maintenance.py $(ARGS)

migrate: package
	$(SUBMIT) /home/jovyan/work/jobs/migrate.py $(ARGS)

profile: package
	$(SUBMIT) /home/jovyan/work/jobs/profile_sources.py $(ARGS)

status: package
	$(SUBMIT) /home/jovyan/work/jobs/status.py $(ARGS)

rollback: package        ## make rollback TO=<run_id> | TAG=<tag> ARGS="--tables ..."
	$(SUBMIT) /home/jovyan/work/jobs/rollback.py $(if $(TO),--to-run $(TO)) $(if $(TAG),--tag $(TAG)) $(ARGS)

layout-experiments: package   ## file-layout experiments (bench/layout_experiments.py)
	$(SUBMIT) /home/jovyan/work/bench/layout_experiments.py $(ARGS)

skew-experiments: package   ## hot-key skew: shuffle join vs AQE skew-join vs broadcast
	$(SUBMIT) /home/jovyan/work/bench/skew_experiments.py $(ARGS)

scale-test: package   ## events phase at N x volume, rows replicated in flight (bench/scale_test.py)
	$(SUBMIT) /home/jovyan/work/bench/scale_test.py $(ARGS)

impact: package          ## what each data problem does to the promotion lifts
	$(SUBMIT) /home/jovyan/work/jobs/impact.py $(ARGS)

facts: package           ## the summary tables quoted in the reports
	$(SUBMIT) /home/jovyan/work/jobs/facts_for_docs.py $(ARGS)

reconcile: package
	$(SUBMIT) /home/jovyan/work/jobs/status.py --reconciliation $(ARGS)

# pytest is not in the image: installed once into ./.pylibs (gitignored).
test-deps:
	$(COMPOSE) exec -T spark pip install -q --target /home/jovyan/work/.pylibs pytest==8.4.2

baseline-deps:   ## DuckDB for bench/single_machine.sh (git-ignored .pylibs)
	$(COMPOSE) exec -T spark pip install -q --target /home/jovyan/work/.pylibs duckdb==1.4.1

test:
	$(COMPOSE) exec -T -w /home/jovyan/work spark bash -c \
	  'PYTHONPATH=/home/jovyan/work/.pylibs:$$SPARK_HOME/python:$$(ls $$SPARK_HOME/python/lib/py4j-*.zip) \
	   python -m pytest -q -p no:cacheprovider tests'

baseline:
	bash bench/pandas_baseline.sh
