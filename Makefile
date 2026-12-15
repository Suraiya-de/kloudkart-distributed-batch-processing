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

# The settings and targets live in make/*.mk; vars.mk must come first, docker.mk next so `make` with no target runs `up`.
include make/vars.mk
include make/docker.mk
include make/data.mk
include make/jobs_run.mk
include make/jobs_admin.mk
include make/bench.mk
include make/test.mk
