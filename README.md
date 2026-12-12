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
| [decisions/](decisions/) | Architecture decision records |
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
| `marts.promo_performance` | one promotion | none | in-window vs comparable ordinary days |
| `marts.promo_baseline_days` | promotion x baseline day | none | which days each promotion was compared with |
| `audit.*` | runs, reconciliation, dq_results, source_files, schema_migrations | | the paper trail |

## Running it

```bash
cp resources/.env.example .env       # set COHORT, JUPYTER_TOKEN; WORK_DIR=..
make up                              # start the containers (compose files untouched)
make generate                        # full history  (make generate-dev: 2 % copy)
make migrate                         # apply schema/layout migrations (idempotent)
make rebuild                         # full rebuild: curated tables + marts, published atomically
make month M=2026-03                 # reprocess one month only
make verify-month M=2026-03          # prove month reprocess == full rebuild, other months untouched
make maintain                        # compaction, snapshot expiry, orphan clean-up
make status                          # did the last run finish? what is published?
make reconcile                       # + row reconciliation of the last run
make rollback TO=<run_id>            # every table back to what that run published
make profile                         # data diagnosis queries -> evidence/findings
make impact                          # what each data problem does to the promotion lifts
make layout-experiments              # file-layout experiments -> evidence/layout
make test                            # unit tests (make test-deps once)
```

Development copy: `make rebuild DATA=dev KK_ENV=dev` writes to `dev_*`
namespaces and can never touch what Adwoa queries.

## Repository layout

```
kloudkart/        the pipeline package (pure DataFrame transforms + I/O orchestration)
  schemas.py      explicit schemas + contract versions for every raw source
  contracts.py    footer validation, routing, loud failure on drift
  transform.py    cleaning rules (built-in functions only, unit-tested)
  pipeline.py     one code path for full rebuild and single month
  dq.py           reconciliation, corrections classification, quality gate
  marts.py        hourly and daily activity, promotion performance
  runtime.py      run id, lock, phases, run log, staging/publish
  migrations.py   requirement changes applied to existing tables
  tables.py       Iceberg DDL (v1)
jobs/             spark-submit entry points
bench/            Pandas baseline, single-machine alternative, stage reports
tests/            unit tests on synthetic rows
evidence/         run logs, stage metrics, profiles: the numbers quoted in the reports
```

## Constraints honoured

* Every raw source read with an explicit schema; footers validated first; no inference, no merging.
* Only built-in Spark functions on events and order lines; no Python or pandas UDFs.
* Raw exports never modified; output only in the `lake` catalog and this repository.
* All measurements inside the provided containers with their pinned limits.
* The only secret (Jupyter token) lives in `.env`, which is git-ignored.
