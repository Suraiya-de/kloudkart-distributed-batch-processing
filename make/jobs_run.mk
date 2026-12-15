# Job targets that build data: full rebuild, one month, month verification and rollback.

# rebuild: package first, then submit jobs/rebuild.py with the chosen profile
rebuild: package
	$(SUBMIT) /home/jovyan/work/jobs/rebuild.py --profile $(PROFILE) $(ARGS)

# month: package first, refuse to run without M, then submit jobs/reprocess_month.py for that month
month: package
	@test -n "$(M)" || (echo "usage: make month M=YYYY-MM" && exit 2)
	$(SUBMIT) /home/jovyan/work/jobs/reprocess_month.py --month $(M) --profile $(PROFILE) $(ARGS)

# verify-month: package first, refuse to run without M, then submit jobs/verify_month.py for that month
verify-month: package
	@test -n "$(M)" || (echo "usage: make verify-month M=YYYY-MM" && exit 2)
	$(SUBMIT) /home/jovyan/work/jobs/verify_month.py --month $(M) --profile $(PROFILE) $(ARGS)

# rollback: package first, then submit jobs/rollback.py with --to-run and/or --tag when TO or TAG is set
rollback: package        ## make rollback TO=<run_id> | TAG=<tag> ARGS="--tables ..."
	$(SUBMIT) /home/jovyan/work/jobs/rollback.py $(if $(TO),--to-run $(TO)) $(if $(TAG),--tag $(TAG)) $(ARGS)
