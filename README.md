# Kloud Kart: two years of history, curated

Batch pipeline that turns two years of raw storefront and order exports into a
curated, correctable, queryable history (Apache Iceberg tables in the catalog
`lake`), and answers Nana's question: **what did the promotions actually do?**

Everything runs on one ordinary machine inside the provided containers
(Spark 4.1 local mode: 4 CPUs / 6 GB; the "laptop": 2 CPUs / 2 GB).

| Read this | For |
|---|---|
| [memo.md](memo.md) | The answer for Nana, in business language |
| [data_findings.md](data_findings.md) | Every data problem, how it was found, what it would do to the numbers, row reconciliation |
| [runtime_report.md](runtime_report.md) | Measurements: Pandas failure, Spark runs, tuning, file layout, targets |
| [decisions/](decisions/) | Architecture decision records: [001 distributed processing, 1x and 3x](decisions/ADR-001-distributed-processing.md) · [002 table layout](decisions/ADR-002-curated-table-layout.md) · [003 duplicates and corrections](decisions/ADR-003-duplicates-and-corrections.md) · [004 uneven work (skew)](decisions/ADR-004-uneven-work-across-tasks.md) · [005 measuring lift](decisions/ADR-005-measuring-promotion-lift.md) · [006 contracts and write-audit-publish](decisions/ADR-006-contracts-and-write-audit-publish.md) |
| [runbooks/recovery.md](runbooks/recovery.md) | On call: did it finish, recover, re-run a month, roll back |
| [postmortems/](postmortems/) | Incident drills |
| [improvement.md](improvement.md) | The improvement beyond the brief |
| [docs/querying.md](docs/querying.md) | How Adwoa queries the tables (SQL examples, time travel) |

## Architecture

```mermaid
flowchart LR
  subgraph raw["Raw exports (read-only evidence)"]
    CS["clickstream/<br/>legacy year=/month=<br/>platform ingest_date="]
    OR["orders/<br/>export_date="]
    REF["reference/<br/>products, promotions"]
    FC["corrections/<br/>finance_corrections.csv"]
  end
  subgraph job["Batch job (rebuild or one month)"]
    C1["1 discover + schema contracts<br/>(fail loudly on drift)"]
    C2["2 unify + validate<br/>(quarantine with reason)"]
    C3["3 de-duplicate<br/>(events: key-only shuffle;<br/>orders: latest export wins)"]
    C4["4 Finance corrections<br/>MERGE + before/after tags"]
    C5["5 reconcile + DQ gate"]
    C6["6 marts"]
  end
  subgraph lake["Iceberg catalog lake"]
    ST[("staging branch<br/>(invisible to readers)")]
    MAIN[("main<br/>curated.* / marts.*")]
    AUD[("audit.*<br/>runs, reconciliation,<br/>dq_results, source_files")]
  end
  CS & OR & REF & FC --> C1 --> C2 --> C3 --> ST
  ST --> C4 --> ST
  ST --> C5 --> C6 --> ST
  C5 -. results .-> AUD
  ST == "7 publish: fast-forward<br/>only if every check passed" ==> MAIN
  MAIN --> A["Adwoa (SQL)"]
  MAIN --> M5B["Module 5B live pipeline"]
```

**Write-audit-publish.** Every write lands on each table's `staging` branch.
Readers only ever see `main`, which is fast-forwarded in one step after the
row reconciliation and the data-quality gate pass. A job killed half-way
leaves `main` exactly as it was; re-running the same command recovers.

### Tables

| Table | Grain | Partitioning | Notes |
|---|---|---|---|
| `curated.events` | one storefront event | months(event_ts) | both platforms, one vocabulary, de-duplicated |
| `curated.order_lines` | (order_id, line_no) | months(order_ts) | latest export wins, clock fix, Finance corrections + reason (M002) |
| `curated.products`, `curated.promotions` | reference | none | |
| `curated.finance_corrections` | one row of Finance's list | none | what became of every row (applied, duplicate, orphan...) |
| `curated.quarantine` | one rejected raw row | (source, period_month) | raw row as JSON + reason |
| `marts.hourly_activity` | hour x category | years | basis of promotion windows and baselines |
| `marts.daily_category_activity` | day x category | years | Adwoa's "last 90 days by day and category" (M001) |
| `marts.promo_performance` | one promotion | none | in-window vs comparable ordinary days; lift range + trust grade with reasons (M005, improvement.md) |
| `marts.promo_baseline_days` | promotion x baseline day | none | which days each promotion was compared with |
| `audit.*` | runs, reconciliation, dq_results, source_files, schema_migrations | | the paper trail |

## Running it

The project runs on Windows with Docker Desktop only (no WSL distribution, no
extra tools); the one-time setup is the first lines of the block below. Every command
below goes through the `kk` launcher (`kk.cmd`; type `.\kk.cmd` in PowerShell).

```
copy resources\.env.example .env     # set COHORT, JUPYTER_TOKEN; WORK_DIR=..
kk up                              # start the containers (compose files untouched)
kk generate                        # full history  (kk generate-dev: 2 % copy)
kk migrate                         # apply schema/layout migrations (idempotent)
kk rebuild                         # full rebuild: curated tables + marts, published atomically
kk month 2026-03                 # reprocess one month only
kk verify-month 2026-03          # prove month reprocess == full rebuild, other months untouched
kk maintain                        # compaction, snapshot expiry, orphan clean-up
kk status                          # did the last run finish? what is published?
kk reconcile                       # + row reconciliation of the last run
kk rollback <run_id>            # every table back to what that run published
kk profile                         # data diagnosis queries -> evidence/findings
kk impact                          # what each data problem does to the promotion lifts
kk facts                           # seasons, weekdays, promotion statistics quoted in the reports
kk layout-experiments              # file-layout experiments -> evidence/layout
kk skew-experiments                # hot-key skew: shuffle join vs AQE vs broadcast -> evidence/skew
kk scale-test --replicas 3 --scope 2025-11   # N x volume without storing it -> evidence/scale
kk generate-scales 0.05 0.1        # extra copies of the cohort at other scales -> /data/scale_*
kk pandas-baseline                 # the analyst's script on the 2 GB laptop -> evidence/baseline
kk single-machine spark 1          # DuckDB alternative -> evidence/baseline
kk tuning-ladder                   # tuning before/after rows -> evidence/tuning
kk schedule-install 02:00           # rebuild every night through Windows Task Scheduler (kk schedule-status shows the result)
kk test                            # unit tests (kk test-deps once)
kk baseline-deps                   # DuckDB 1.4.1 for bench/duckdb_pipeline.py (once)
```

Development copy: set `KK_DATA=dev` and `KK_ENV=dev` (for example
`set KK_ENV=dev` in Command Prompt), then `kk rebuild`; it writes to `dev_*`
namespaces and can never touch what Adwoa queries.

## Repository layout

```
kloudkart/        the pipeline package (pure DataFrame transforms + I/O orchestration);
                  every module is a folder of small files (<= 50 lines each) that its
                  __init__.py re-exports, so `from kloudkart import marts` still works
  schemas/     explicit schemas + contract versions for every raw source
  contracts/   footer validation, routing, loud failure on drift
  transform/   cleaning rules (built-in functions only, unit-tested)
  pipeline/    one code path for full rebuild and single month
  dq/          reconciliation, corrections classification, quality gate
  marts/       hourly and daily activity, promotion performance
  config/      settings from environment variables, history dates, table names
  spark/       Spark session and the tuning profiles
  cli/         shared argument handling (checked month, profile, overrides)
  runtime/     run id, lock, phases, run log, staging/publish
  migrations/  requirement changes applied to existing tables
  tables/      Iceberg DDL (v1)
jobs/             spark-submit entry points: rebuild, reprocess_month, verify_month, migrate,
                  maintenance, rollback, status, profile_sources, impact, facts_for_docs;
                  the larger ones keep their helpers in jobs/<name>_parts/
bench/            DuckDB alternative (duckdb_pipeline.py), scale_test.py, layout_experiments.py,
                  skew_experiments.py, stage_report.py, mem_probe.py, set_distribution.py;
                  the commands that drive them are `kk generate-scales`, `kk pandas-baseline`,
                  `kk single-machine` and `kk tuning-ladder`;
                  helpers live in bench/<name>_parts/
tests/            unit tests on synthetic rows
  conftest.py                  shared local Spark session
  test_transform_*.py          cleaning rules (events, orders, dedupe, paths, scans)
  test_contracts_match.py      schema contracts
  test_dq_corrections.py       finance corrections classification
  test_marts_*.py              hourly/daily marts and promotion lift
  test_cli.py                  month argument checks
  helpers_*.py                 row builders shared by the test files
decisions/        architecture decision records (ADR-001 to ADR-006)
runbooks/         recovery.md: what to do when a run fails
postmortems/      blameless post-mortems (TEMPLATE.md and the first one, 13-14 Dec 2026)
docs/             querying.md: how to query the published tables
conf/             log4j2.properties for the Spark driver
resources/        provided starter kit: docker-compose.yml, generator, .env.example
evidence/         run logs, stage metrics, profiles: the numbers quoted in the reports
kk.cmd, kk.ps1    the Windows launcher (`kk help` lists the commands); its command groups live in kk/*.ps1
```

## Versions

Nothing is installed on the host except Docker. Python 3.13, Spark 4.1.2, Scala 2.13
and Java 21 all come from the pinned image `quay.io/jupyter/pyspark-notebook:2026-07-13`
(see `resources/docker-compose.yml`); `pytest` is pinned to 8.4.2 in `kk/cmd_test.ps1`.
Settings that differ between machines (`COHORT`, `JUPYTER_TOKEN`, `KK_ENV`,
`KK_DATA`, `KK_PROFILE`, `KK_LAKE_DIR`, `KK_DATA_ROOT`, `KK_EVIDENCE_DIR`, the disk
thresholds `KK_MIN_FREE_*`) are environment variables, never edited in code.

Spelling: British in prose and comments (catalogue, organised); Spark and
Iceberg's own names (`catalog`, `spark.catalog`) are kept as they are.

## Constraints honoured

* Every raw source read with an explicit schema; footers validated first; no inference, no merging.
* Only built-in Spark functions on events and order lines; no Python or pandas UDFs.
* Raw exports never modified; output only in the `lake` catalog and this repository.
* All measurements inside the provided containers with their pinned limits.
* The only secret (Jupyter token) lives in `.env`, which is git-ignored.
