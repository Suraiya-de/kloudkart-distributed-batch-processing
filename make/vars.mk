# Shared settings: shell, the docker compose command, defaults for data/env/profile, and the spark-submit command.

# use bash so recipes can use bash features
SHELL := /bin/bash

# docker compose command line (continued on the next line): project name, project dir, compose file, env file
COMPOSE := docker compose -p kloudkart --project-directory resources \
           -f resources/docker-compose.yml --env-file .env

# which dataset folder to read: history (full) or dev (2 % copy); override on the command line
DATA ?= history

# which environment prefix to publish into: prod or dev
KK_ENV ?= prod

# Spark tuning profile passed to the jobs: tuned or default
PROFILE ?= tuned

# month for the month/verify-month targets, empty by default
M ?=

# extra arguments passed straight through to the job
ARGS ?=

# run a command in the spark container with the data root and environment set (line continues on next line)
EXEC := $(COMPOSE) exec -T -e KK_DATA_ROOT=/home/jovyan/data/$(DATA) -e KK_ENV=$(KK_ENV) spark

# spark-submit with the log4j file and the zipped kloudkart package (continues on the next two lines)
SUBMIT := $(EXEC) spark-submit \
          --driver-java-options "-Dlog4j.configurationFile=/home/jovyan/work/conf/log4j2.properties" \
          --py-files /home/jovyan/work/dist/kloudkart.zip

# every target name that is a command, not a file (continued on the next line)
.PHONY: layout-experiments skew-experiments scale-test rollback profile impact facts test-deps baseline-deps verify-month up down ps logs history-ui generate-dev generate package rebuild month \
        corrections maintain migrate status reconcile test baseline bench shell
