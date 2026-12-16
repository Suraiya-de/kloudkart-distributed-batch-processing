# Prints the rollback plan (current main vs target snapshot per table) and refuses expired snapshots.
def print_plan(spark, s, plan: dict[str, int]) -> None:  # shows the table and stops if a target snapshot is gone
    """Prints each table's current and target snapshot and exits if a target snapshot has been expired."""
    print(f"{'table':22s} {'current main':>20s} -> {'target':>20s}")  # column headings
    for n, sid in plan.items():  # one line per table in the plan
        t = s.table(n)  # full table name
        cur = spark.sql(f"SELECT snapshot_id FROM {t}.refs WHERE name = 'main'").first()[0]  # snapshot main points at now
        exists = spark.sql(f"SELECT 1 FROM {t}.snapshots WHERE snapshot_id = {sid}").count()  # 0 if maintenance expired it
        note = "" if exists else "   MISSING (expired by maintenance)"  # flags an expired target
        print(f"{n:22s} {cur:>20d} -> {sid:>20d}{'   (already)' if cur == sid else ''}{note}")  # the plan line itself
        if not exists:  # the target cannot be restored
            raise SystemExit(f"{t}: snapshot {sid} no longer exists; choose a newer run or a tag")  # stops with an explanation
