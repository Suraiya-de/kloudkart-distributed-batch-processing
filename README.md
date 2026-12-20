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

### ETL flow

![Kloud Kart ETL flow: extract, transform, load](docs/architecture/etl-flow.svg)

Editable source: [etl-flow.drawio](docs/architecture/etl-flow.drawio) (spec: [etl-flow.yaml](docs/architecture/etl-flow.yaml)).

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

The minimum to get from nothing to the curated tables (Docker Desktop is the only
requirement; run these from a terminal in this folder):

```
copy resources\.env.example .env     (then set COHORT and JUPYTER_TOKEN in .env)
.\kk.cmd up                           start the Spark container
.\kk.cmd generate                     write the raw exports for your cohort
.\kk.cmd migrate                      create the tables
.\kk.cmd rebuild                      build everything (about 20 minutes)
```

Then `.\kk.cmd month YYYY-MM` reprocesses one month, `.\kk.cmd status` shows the last
runs and `.\kk.cmd help` lists every command. If a run fails, see
[runbooks/recovery.md](runbooks/recovery.md).

## Repository layout

```
kloudkart/        the pipeline package (pure DataFrame transforms + I/O orchestration);
                  every module is a folder of small files (<= 60 lines each) that its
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
requirements/     pinned test and baseline dependencies (pytest, duckdb)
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
(see `resources/docker-compose.yml`). The two extra dependencies are pinned in
`requirements/`: `pytest==8.4.2` for the tests (`kk test-deps`) and `duckdb==1.4.1` for the
single-machine baseline (`kk baseline-deps`). Both install into the git-ignored `.pylibs`.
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
