# Applies the rollback: moves each table's main branch to the planned snapshot (no data rewritten or deleted).
def apply_plan(spark, s, ctx, plan: dict[str, int]) -> None:  # restores every table in the plan and records it as published
    """Moves each planned table's main branch to its target snapshot, records it as published and prints a count."""
    for n, sid in plan.items():  # one procedure call per table
        spark.sql(f"CALL lake.system.set_current_snapshot(table => '{s.table(n)}', "  # Iceberg moves main to the snapshot
                  f"snapshot_id => {sid})")  # the target snapshot id
        ctx.published[s.table(n)] = sid  # records the new published snapshot in the run record
    print(f"rolled back {len(plan)} tables; `kk status` shows the new state")  # tells the operator what happened
