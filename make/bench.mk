# Benchmark and report targets, each submitted to Spark through the shared SUBMIT command.

# layout-experiments: package first, then submit bench/layout_experiments.py
layout-experiments: package   ## file-layout experiments (bench/layout_experiments.py)
	$(SUBMIT) /home/jovyan/work/bench/layout_experiments.py $(ARGS)

# skew-experiments: package first, then submit bench/skew_experiments.py
skew-experiments: package   ## hot-key skew: shuffle join vs AQE skew-join vs broadcast
	$(SUBMIT) /home/jovyan/work/bench/skew_experiments.py $(ARGS)

# scale-test: package first, then submit bench/scale_test.py
scale-test: package   ## events phase at N x volume, rows replicated in flight (bench/scale_test.py)
	$(SUBMIT) /home/jovyan/work/bench/scale_test.py $(ARGS)

# impact: package first, then submit jobs/impact.py
impact: package          ## what each data problem does to the promotion lifts
	$(SUBMIT) /home/jovyan/work/jobs/impact.py $(ARGS)

# facts: package first, then submit jobs/facts_for_docs.py
facts: package           ## the summary tables quoted in the reports
	$(SUBMIT) /home/jovyan/work/jobs/facts_for_docs.py $(ARGS)
