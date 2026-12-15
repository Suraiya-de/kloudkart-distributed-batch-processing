# Test targets: install pytest and duckdb into .pylibs, run the unit tests, run the pandas baseline.

# test-deps: install pytest once into ./.pylibs inside the container (gitignored folder)
test-deps:
	$(COMPOSE) exec -T spark pip install -q --target /home/jovyan/work/.pylibs pytest==8.4.2

# baseline-deps: install DuckDB into ./.pylibs for bench/single_machine.sh
baseline-deps:   ## DuckDB for bench/single_machine.sh (git-ignored .pylibs)
	$(COMPOSE) exec -T spark pip install -q --target /home/jovyan/work/.pylibs duckdb==1.4.1

# test: run pytest inside the container with the local pylibs and the Spark python path (recipe is three physical lines)
test:
	$(COMPOSE) exec -T -w /home/jovyan/work spark bash -c \
	  'PYTHONPATH=/home/jovyan/work/.pylibs:$$SPARK_HOME/python:$$(ls $$SPARK_HOME/python/lib/py4j-*.zip) \
	   python -m pytest -q -p no:cacheprovider tests'

# baseline: run the pandas baseline script on the host shell
baseline:
	bash bench/pandas_baseline.sh
