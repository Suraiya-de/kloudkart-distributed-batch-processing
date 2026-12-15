# Data generation targets and the packaging step that zips the kloudkart package for Spark.

# generate-dev: write the 2 % development copy of the history (cohort comes from the COHORT variable in the container)
generate-dev:
	$(COMPOSE) exec -T spark bash -c 'python /home/jovyan/tools/generate_history.py --cohort "$$COHORT" --out /home/jovyan/data/dev --scale 0.02'

# generate: write the full two-year history (cohort comes from the COHORT variable in the container)
generate:
	$(COMPOSE) exec -T spark bash -c 'python /home/jovyan/tools/generate_history.py --cohort "$$COHORT" --out /home/jovyan/data/history'

# package: recreate dist/, delete the old zip and compiled caches, then zip the kloudkart package
# The jobs import the kloudkart package; ship it to Spark as a zip so the
# Python workers see exactly the code the driver runs.
package:
	@mkdir -p dist && rm -f dist/kloudkart.zip && find kloudkart -name __pycache__ -prune -exec rm -rf {} + && python3 -m zipfile -c dist/kloudkart.zip kloudkart
