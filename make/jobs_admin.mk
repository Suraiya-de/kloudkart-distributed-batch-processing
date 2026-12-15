# Job targets that look after the tables: maintenance, migration, profiling, status and reconciliation.

# maintain: package first, then submit jobs/maintenance.py
maintain: package
	$(SUBMIT) /home/jovyan/work/jobs/maintenance.py $(ARGS)

# migrate: package first, then submit jobs/migrate.py
migrate: package
	$(SUBMIT) /home/jovyan/work/jobs/migrate.py $(ARGS)

# profile: package first, then submit jobs/profile_sources.py
profile: package
	$(SUBMIT) /home/jovyan/work/jobs/profile_sources.py $(ARGS)

# status: package first, then submit jobs/status.py
status: package
	$(SUBMIT) /home/jovyan/work/jobs/status.py $(ARGS)

# reconcile: package first, then submit jobs/status.py with --reconciliation
reconcile: package
	$(SUBMIT) /home/jovyan/work/jobs/status.py --reconciliation $(ARGS)
