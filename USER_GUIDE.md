# User guide: running the Kloud Kart pipeline

This guide takes you from a fresh clone to published Iceberg tables and the
promotion answer. For what the results mean, read [memo.md](memo.md); for the design,
read [README.md](README.md) and [decisions/](decisions/).

## 1. What you need

* Windows 10/11 with **Docker Desktop** running (Linux containers). Nothing else is installed on the host: Python, Spark, Java and Iceberg all come from the pinned container image.
* About 6 GB of RAM free for Docker, and enough disk for the generated history (the launcher refuses to start a run when free space is below its thresholds).
* PowerShell or Command Prompt, opened in the repository root.
* The `kk` launcher: [kk.cmd](kk.cmd), [kk.ps1](kk.ps1) **and the `kk/` folder** (all tracked in git, so a normal clone has them).

In PowerShell, run the launcher as `.\kk.cmd <command>`; in Command Prompt, `kk <command>`.

## 2. One-time setup

```
copy resources\.env.example .env
```

Edit `.env`:

| Setting | Meaning |
|---|---|
| `COHORT` | Your cohort name exactly as given to you; it seeds the generated data |
| `JUPYTER_TOKEN` | A long random string of your own; never reuse a real password |
| `WORK_DIR` | Where data, the Iceberg warehouse and Spark logs live (`..` or `./work`) |
| `JUPYTER_PORT`, `SPARK_UI_PORT`, `HISTORY_PORT` | Change only if something else uses those ports |

`.env` is git-ignored. Never commit it.

Then:

```
kk help        # lists every command
kk up          # starts the containers
kk test-deps   # once: installs the pinned pytest (only needed for kk test)
```

## 3. Run the pipeline (in this order)

```
kk generate    # create the full two-year raw history  (kk generate-dev: small 2 % copy)
kk migrate     # create/upgrade table layouts (safe to repeat)
kk rebuild     # full rebuild: curated tables and marts, published atomically
kk status      # did the last run finish? what is published?
kk reconcile   # row reconciliation of the last run (every raw row accounted for)
```

Every write lands on a `staging` branch and is published to `main` in one step
only after reconciliation and the data-quality gate pass. If a run dies half-way,
readers still see the previous result; just run the same command again.

### Try it safely first

Use the development copy, which writes to `dev_*` namespaces and cannot touch
what analysts query:

```
set KK_ENV=dev
set KK_DATA=dev
kk generate-dev
kk rebuild
```

(PowerShell: `$env:KK_ENV="dev"; $env:KK_DATA="dev"`.)

## 4. Everyday tasks

| Task | Command |
|---|---|
| Reprocess one month | `kk month 2026-03` |
| Prove a month reprocess equals a full rebuild | `kk verify-month 2026-03` |
| Compaction, snapshot expiry, orphan clean-up | `kk maintain` |
| Undo a run (tables return to what that run published) | `kk rollback <run_id>` |
| Rebuild every night at 02:00 | `kk schedule-install 02:00` then `kk schedule-status` |
| Run the unit tests | `kk test` |

If something fails, follow [runbooks/recovery.md](runbooks/recovery.md).

## 5. Look at the results

* **Query the tables** (SQL examples, time travel): [docs/querying.md](docs/querying.md). JupyterLab is at `http://localhost:8888` (use your `JUPYTER_TOKEN`); the Spark UI is on port 4040 while a job runs.
* **Tables:** `curated.events`, `curated.order_lines`, `marts.hourly_activity`, `marts.daily_category_activity`, `marts.promo_performance` and others, listed in [README.md](README.md).
* **The answer:** `marts.promo_performance` holds the lift and a trust grade per promotion; [memo.md](memo.md) explains it in business terms.

## 6. Reproduce the evidence (optional)

| Command | Produces |
|---|---|
| `kk profile` | Data diagnosis queries, saved to `evidence/findings` |
| `kk impact` | What each data problem does to the promotion lifts |
| `kk facts` | Statistics quoted in the reports |
| `kk layout-experiments` | File-layout experiments, `evidence/layout` |
| `kk skew-experiments` | Shuffle join vs AQE vs broadcast, `evidence/skew` |
| `kk scale-test --replicas 3 --scope 2025-11` | 3x volume without storing it, `evidence/scale` |
| `kk generate-scales 0.05 0.1` | Extra copies of the cohort at other scales |
| `kk pandas-baseline` | Analyst's Pandas script on the 2 GB "laptop", `evidence/baseline` |
| `kk baseline-deps` then `kk single-machine spark 1` | DuckDB alternative, `evidence/baseline` |
| `kk tuning-ladder` | Tuning before/after rows, `evidence/tuning` |

These can take a long time; run them after a successful `kk rebuild`.

## 7. Troubleshooting

| Symptom | Likely cause and fix |
|---|---|
| Launcher cannot find `kk/...ps1` | The `kk/` folder is missing or moved; restore it next to `kk.cmd` |
| Docker errors or containers not found | Start Docker Desktop, then `kk up` |
| Port already in use | Change the port in `.env`, then `kk up` again |
| Run refuses to start | Free disk space (see the `KK_MIN_FREE_*` thresholds) or another run holds the lock; check `kk status` |
| Run stopped part-way | Re-run the same command; check `kk status` and [runbooks/recovery.md](runbooks/recovery.md) |
| Wrong published numbers | `kk rollback <run_id>` to the last good run |

## 8. Stopping

`kk down` stops the containers and removes them. Data stays in `WORK_DIR`.
