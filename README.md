# Banking Data Platform

[Tiếng Việt](README.vi.md) · [Superset dashboards](docs/SUPERSET.md)

<p align="center">
  <strong>End-to-End Batch & Near-Real-Time Lakehouse Architecture for Banking Analytics</strong>
</p>

<p align="center">
  Apache Spark · Apache Iceberg · MinIO · Apache Airflow · Debezium · Kafka · Trino · dbt · OpenMetadata
</p>

<p align="center">
  <a href="https://github.com/minzi03/banking_data_platform/actions">
    <img
      alt="CI"
      src="https://img.shields.io/badge/CI-GitHub%20Actions-2088FF?logo=githubactions&logoColor=white"
    >
  </a>
  <img
    alt="Python"
    src="https://img.shields.io/badge/Python-3.10+-3776AB?logo=python&logoColor=white"
  >
  <img
    alt="Spark"
    src="https://img.shields.io/badge/Apache%20Spark-3.5.3-E25A1C?logo=apachespark&logoColor=white"
  >
  <img
    alt="Iceberg"
    src="https://img.shields.io/badge/Apache%20Iceberg-1.6.0-2D6CDF"
  >
  <img
    alt="Airflow"
    src="https://img.shields.io/badge/Apache%20Airflow-2.10-017CEE?logo=apacheairflow&logoColor=white"
  >
  <img
    alt="License"
    src="https://img.shields.io/badge/License-MIT-green"
  >
</p>

---

## Executive summary

> The [evidence manifest](docs/evidence/metrics-manifest.yaml) records a full run on 2026-11-23 at commit `3d4313f` for `cob_dt=2026-10-16`. Status was **warning** due to README drift. These observations apply to that run.

An end-to-end, production-like banking lakehouse built to show how batch, CDC, data quality, governance, analytical serving and CI/CD fit together as **one platform** rather than a collection of isolated pipelines.

Operational banking data is ingested from PostgreSQL through both a batch and a CDC path, processed with Apache Spark, stored in Apache Iceberg, orchestrated by Airflow, and published for analytical access through Trino and dbt.

The verified dataset holds **23,000 distinct financial transactions in the 2026-10-16 runtime snapshot** across the account, card and online domains — a figure that was itself corrected after the original count summed the same logical transactions across several physical snapshots.

Spark owns history: **19 historical Gold models**, partitioned by close-of-business date. The dbt inventory declares **23 current-serving models** in `dbt/models/serving/`. Trino observed 23 serving objects with zero snapshot alignment violations in the recorded run.

Correctness is verified from platform state rather than inferred from successful job logs. Snapshot alignment, join grain, CDC current state, business-date semantics, and published metrics are each guarded by executable checks.

CI goes past unit tests. A reproducible Docker-based Trino/Iceberg topology runs **34 Trino-backed integration tests** against real pipeline output, including a real SCD Type 2 transition. The gate is path-aware, blocks the pull request when it is relevant, and was deliberately negative-tested: an intentional data assertion failure was pushed, the pull request went red, and the revert restored it.

Two principles shaped that work.

> **A green test is only valuable if the invariant itself is correct.**
>
> **A fallback that looks defensive can be a fabricated measurement.**

Several defects surfaced not because a job crashed, but because a previously green path was validating the wrong thing or suppressing the real failure signal. They are written up in [Engineering Decisions & Failures Found](#engineering-decisions--failures-found).

---

## Superset dashboards

These six dashboards show simulated banking data as of 13 December 2026. Click an image for the full-size view. [Dashboard guide in Vietnamese](docs/SUPERSET.md)

| Executive overview | Customer 360 |
| :---: | :---: |
| [![Executive overview](docs/assets/superset/executive-summary.png)](docs/assets/superset/executive-summary.png) | [![Customer 360](docs/assets/superset/customer-360.png)](docs/assets/superset/customer-360.png) |

| Loan portfolio | Account transactions |
| :---: | :---: |
| [![Loan portfolio](docs/assets/superset/loan-portfolio.png)](docs/assets/superset/loan-portfolio.png) | [![Account transactions](docs/assets/superset/transaction-analytics.png)](docs/assets/superset/transaction-analytics.png) |

| Fraud monitoring | Merchant QR/POS payments |
| :---: | :---: |
| [![Fraud monitoring](docs/assets/superset/fraud-monitoring.png)](docs/assets/superset/fraud-monitoring.png) | [![Merchant QR/POS payments](docs/assets/superset/merchant-payments.png)](docs/assets/superset/merchant-payments.png) |

## What is this project?

**Banking Data Platform** is a production-like data engineering project that implements two complementary ingestion paths for banking workloads:

- **Scheduled batch processing** through a Bronze → Silver → Gold Medallion Lakehouse.
- **Near-real-time Change Data Capture (CDC)** using PostgreSQL WAL, Debezium, Kafka, and Spark Structured Streaming.

The platform combines:

- **Apache Spark** for batch and streaming processing
- **Apache Iceberg + MinIO** for lakehouse storage
- **Apache Airflow** for orchestration
- **Trino + dbt** for analytical publication and query access
- **OpenMetadata** for catalog, lineage, and governance
- **Prometheus + Grafana** for CDC freshness observability
- **Dead Letter Queue (DLQ)** handling for malformed CDC events

PostgreSQL remains the **operational source of truth**.

The operational control plane records lifecycle rows for the EOD reconciliation,
data-quality, contract-validation, and serving-sync boundaries in
`opslakehouse.pipeline_run_log`; read-only reports expose failed, stale-running,
and latest-successful runs without mutating pipeline state. Reconciliation results
preserve the legacy gate status while also recording explicit business outcomes.

The batch and CDC paths produce different derived representations:

```text
Silver SCD1/SCD2
= historical analytical representation

Silver Current
= latest CDC-derived representation
```

### Business scenario

The platform is modeled on **retail banking** workloads — the same shape as a bank acquiring QR/POS payments for merchants (merchant onboarding, account/transaction facts, card & digital channels). The mapping below shows how the technical components answer real business questions:

| Business question | Platform answer |
|---|---|
| Who is the customer, and what is their current profile? | `mart_customer_360`, SCD2 dimensions |
| Which segments should we target for campaigns? | RFM, churn-risk, cross-sell, campaign-target marts |
| Is the loan book healthy? | Loan portfolio risk, delinquency, roll-rate, vintage marts |
| Do payment observations match scheduled amounts? | Pure expected-vs-paid helper with explicit tolerance and source-grain limits |
| Are credit metrics source-defined? | Loan/payment grain contract, DPD limitations, and explicit control totals |
| Is there suspicious activity? | AML monitoring + fraud-risk transaction marts |
| How fresh is the near-real-time view? | CDC consolidation → Silver Current + freshness exporter |

This mirrors the **Merchant Acquiring** use case (payment notifications, revenue per store, merchant advisory) analyzed from the course material in [`docs/09-analysis/BOOTCAMP_CURRICULUM_ANALYSIS.md`](docs/09-analysis/BOOTCAMP_CURRICULUM_ANALYSIS.md) §5.2.

---

# Architecture

<p align="center">
  <img src="docs/images/banking_data_platform_architecture_4.png" alt="Banking Data Platform Architecture" width="100%">
</p>

The platform is easier to understand as five cooperating planes than as a list
of technologies. The first four move and shape data; the fifth controls and
verifies all of them.

```text
┌──────────────────────────────────────────────┐
│ 1. Operational sources                       │
│    PostgreSQL — core banking, cards, digital │
└───────────────────────┬──────────────────────┘
                        │  batch path  +  change-data-capture path
                        ▼
┌──────────────────────────────────────────────┐
│ 2. Data movement                             │
│    Spark JDBC · Debezium → Kafka             │
│    Spark Structured Streaming                │
└───────────────────────┬──────────────────────┘
                        ▼
┌──────────────────────────────────────────────┐
│ 3. Lakehouse transformation                  │
│    Bronze → Silver → historical Gold         │
│    Spark on Apache Iceberg                   │
└───────────────────────┬──────────────────────┘
                        ▼
┌──────────────────────────────────────────────┐
│ 4. Analytical serving                        │
│    dbt, executed through Trino               │
│    current-serving Iceberg tables            │
└──────────────────────────────────────────────┘

╔══════════════════════════════════════════════╗
║ 5. Control, governance and evidence          ║
║    Airflow · data contracts · data quality   ║
║    OpenMetadata · CI · evidence manifest     ║
║    — spans planes 1–4, not a stage after them║
╚══════════════════════════════════════════════╝
```

### 1. Operational sources

PostgreSQL is the operational source of truth across three banking domains:
core banking, cards and CRM, and digital banking. Nothing downstream writes
back to it.

### 2. Data movement

Two independent paths leave the source. A scheduled batch path reads over JDBC.
A change-data-capture path streams the write-ahead log through Debezium and
Kafka into Spark Structured Streaming, where malformed events are diverted to a
dead-letter queue instead of failing the micro-batch.

### 3. Lakehouse transformation

Persistent state begins here. Bronze holds a full snapshot per close-of-business
date for reference and dimension data, and loads the three transaction tables
incrementally by business date ([ADR-0018](docs/02-architecture/adr/0018-incremental-transaction-facts.md));
Silver builds SCD Type 1 and Type 2 dimensions and fact tables; historical
Gold holds the business marts. Every layer is partitioned by an explicit
`cob_dt`, and business dates are derived explicitly from UTC storage rather than
inherited from a session timezone.

### 4. Analytical serving

Spark owns history. dbt, executed through Trino, owns current-serving
publication: it reads one explicit snapshot from historical Gold and publishes
the current-serving Iceberg tables. A consumer of those tables never has to
choose a partition, and a missing snapshot fails the build rather than serving
stale data quietly.

Publication and adoption are different claims. The serving tables are built and
tested; no downstream consumer has yet been verified reading them — the
Streamlit dashboard code and this README's SQL examples both query historical
Gold directly. Tracked as TD-7.

### 5. Control, governance and evidence

This plane runs across the other four rather than after them. Airflow
orchestrates and enforces completion contracts between layers; data contracts
and data-quality checks constrain what each layer may contain; OpenMetadata
carries catalog and lineage. CI stands up the whole topology and tests against
real pipeline output. Published metrics come from a versioned evidence manifest
and are drift-checked, so a number in this README cannot diverge from what was
measured.

---

For component relationships and major flows, see
**[ARCHITECTURE.md](ARCHITECTURE.md)**.

For implementation detail — orchestration, CDC semantics, serving mechanics and
time semantics — see
**[docs/architecture/architecture.md](docs/02-architecture/architecture.md)**.

---

# Key Capabilities

| Capability                             | Status         |
| -------------------------------------- | -------------- |
| PostgreSQL batch ingestion             | ✅ Implemented |
| YAML-driven Spark ETL                  | ✅ Implemented |
| Bronze → Silver → Gold processing      | ✅ Implemented |
| SCD Type 1 / Type 2 modeling           | ✅ Implemented |
| Debezium + Kafka CDC                   | ✅ Implemented |
| Spark Structured Streaming             | ✅ Implemented |
| Append-only Bronze CDC                 | ✅ Implemented |
| CDC consolidation into Silver Current  | ✅ Implemented |
| Persisted CDC watermarks               | ✅ Implemented (Iceberg snapshot ID) |
| Idempotent Iceberg MERGE               | ✅ Implemented |
| Dead Letter Queue for malformed events | ✅ Implemented |
| Data contracts and Data Quality        | ✅ Implemented |
| OpenMetadata catalog and lineage       | ✅ Implemented |
| Trino + dbt serving layer              | ✅ Implemented |
| Prometheus + Grafana monitoring        | ✅ Implemented |
| Merchant QR/POS EOD three-way reconciliation | ✅ Runtime-verified (isolated fixture) |
| Merchant settlement-to-transaction reconciliation | ✅ Implemented (aggregate grain) |
| GitHub Actions CI/CD                   | ✅ Implemented |

### Operational capabilities

| Capability                                                | Status         | Where |
| --------------------------------------------------------- | -------------- | ----- |
| Data contracts enforced at layer boundaries               | ✅ Implemented | 34 contract YAMLs |
| Reconciliation between CDC and batch representations      | ✅ Implemented | `code_etl/cdc/reconcile_cdc.py` |
| Schema drift detection with change classification         | ✅ Implemented | `governance/schema_drift.py`, daily DAG |
| Backfill and idempotent replay by explicit `cob_dt`       | ✅ Implemented | `overwritePartitions` per partition |
| Traceability from published number back to its source     | ✅ Implemented | evidence manifest, ADRs, lineage |
| Incident response runbook with a verification step        | ✅ Implemented | [INCIDENT_RUNBOOK.md](docs/04-operations/INCIDENT_RUNBOOK.md), 8 scenarios |
| Operations runbook                                        | ✅ Implemented | [RUNBOOK.md](RUNBOOK.md) |
| Merchant EOD task fails on mismatch          | ✅ Runtime-verified | `ops_eod_reconciliation_dag --merchant-eod`, exit 1 = FAIL |
| Blast-radius limitation stated rather than implied        | ✅ Documented  | [Current Limitations](#current-limitations) |

---

# Verified Portfolio Snapshot

The [manifest](docs/evidence/metrics-manifest.yaml) distinguishes static inventory, runtime queries and manual benchmarks. Run `python scripts/verify_readme_metrics.py` to check the bound claims.

| Metric                     | Verified value | Definition                                                                     |
| -------------------------- | -------------: | ------------------------------------------------------------------------------ |
| Source workloads           |             23 | Executable Bronze ingestion configurations; templates and registries excluded   |
| Bronze batch tables        |             23 | One per ingestion workload                                                      |
| Bronze CDC tables          |              8 | Append-only change-history tables                                               |
| Silver SCD Type 2 dims     |              6 | `dim_customer`, `dim_account`, `dim_product`, `dim_branch`, `dim_merchant`, `dim_store` |
| Silver SCD Type 1 dims     |              6 | Card, employee, device, location, deposit, loan                                 |
| Silver fact tables         |              6 | Transactional, interaction and loan-payment facts                               |
| Silver CDC current-state   |              4 | Current-state CDC tables from the consolidation inventory                       |
| Historical Gold tables     |             19 | Spark-managed Gold history, partitioned by `cob_dt`                             |
| Current-serving model inventory | 23 | Declared SQL files in `dbt/models/serving`; runtime table count is tracked separately |
| Runtime serving tables (2026-11-23 run, cob_dt 2026-10-16) | 23 | Runtime observation from the full-scope manifest run on its recorded commit |
| Curated transactions       |         23,000 | Distinct domain-qualified transactions in the 2026-10-16 runtime snapshot        |
| Debezium connectors        |              3 | Runtime connector definitions                                                   |
| Kafka CDC topics           |             15 | 12 business tables and 3 heartbeat tables                                       |
| Data contracts             |             34 | Governance contract YAMLs                                                       |
| Data-quality check types   |              9 | Supported DQ rule categories                                                    |
| Airflow DAG files          |             22 | Files defining at least one DAG (23 DAG objects — one file defines two)         |
| Airflow DAGs loaded        |             22 | `airflow dags list` — zero import errors                                        |
| Automated tests            |          1,518 | Last static scan on manifest commit: Python `def test_*` functions              |
| Trino integration tests    |             34 | `def test_*` in the two modules the PR-blocking gate executes                    |
| Docker Compose services    |             31 | 27 long-running + 4 one-shot initialization/migration jobs                      |
| CDC current-state rows     | 0 / 0 | Customer / account rows observed in the recorded run                                    |

> The main DAGs cover seven streams and three consolidation targets. The eighth stream and fourth target belong to the isolated TD22 fixture. Online and QR streams use a 10-minute watermark and hash the JSON payload, including operation, timestamp and row values. Exact retries collapse while distinct updates survive. A retry with changed metadata may remain. Existing checkpoints retain old key values until expiry, so a replay across the upgrade can pass once.

**Curated transactions** replaces the previous `4.6M+` claim. That figure counted
`COUNT(*)` across accumulated full-snapshot fact partitions, so the same
transactions were counted once per `cob_dt`. The verified figure counts distinct
`(domain, transaction_id)` pairs within a single snapshot:

```text
account  12,000
card       6,000
online     5,000
─────────────────
total    23,000  distinct curated transaction records
```

**Automated tests** counts source-level `def test_*` functions. The manifest's static scan found 1,518 functions on its recorded commit; this count can change with later code commits. The pytest node count
after parametrization is larger and is tracked separately in the evidence
manifest, so the two never have to be reconciled by hand.

## CDC freshness

| Measure | Value |
| ------- | ----: |
| Median local source→Silver | 409.8s |
| Range | 65.9–576.2s |
| Trials | 5 |
| Consolidation cadence | 600s (`*/10 * * * *`) |

Measured end to end: `t0` is the PostgreSQL `COMMIT`, `t1` is the moment the new
value is readable in `silver.dim_customer_current` **through Trino**. The number
therefore includes waiting for the next scheduled consolidation run, which
dominates it — that is deliberate, because it is the delay a consumer actually
experiences. Re-measured on `portfolio-v1.1`; see
[CDC Freshness Verification](#cdc-freshness-verification) for methodology and
for why it is not comparable to the figure published in `v1.0`.

---

# Engineering Decisions & Failures Found

The numbers above are only worth reading because of how they were arrived at.
Each item below is a defect that existed while the pipeline reported success,
the reason it stayed invisible, and the check that now prevents its return.

Two of them were found in the verification tooling itself.

---

### Join fan-out silently inflated aggregate amounts

Two Gold models joined two raw fact tables at the wrong grain. `COUNT(DISTINCT)`
stayed correct, so the tables looked plausible; only `SUM()` was multiplied.

*Why it stayed hidden:* a fan-out corrupts sums while leaving distinct counts
intact, and nothing compared the two.

*Fix:* each source aggregates to `customer_id` in its own CTE before joining.

*Evidence:* the RFM regression fixture asserts a monetary value of `1500.00` —
ten account transactions and five card transactions at 100 each, with the refund
excluded from monetary value but retained in frequency. The test protects the
corrected join-grain semantics from regression.

---

### The same transaction was counted once per snapshot

The published transaction figure summed `COUNT(*)` across several `cob_dt`
partitions of full-snapshot fact tables, so one logical transaction contributed
once per physical snapshot it appeared in.

*Why it stayed hidden:* every individual query was correct. The error was in
what "a transaction" meant.

*Fix:* count distinct `(domain, transaction_id)` within one snapshot — domain
included, because an id is only unique inside its own namespace.

*Evidence:* the corrected figure is in [Verified Portfolio Snapshot](#verified-portfolio-snapshot);
the retired claim is kept in the evidence manifest under `superseded_claim`
rather than deleted.

---

### Three passing tests protected a wrong assumption

Bronze uniqueness tests compared whole-table `COUNT(*)` against whole-table
`COUNT(DISTINCT key)`. That encodes "Bronze holds exactly one snapshot", which
contradicts a full-snapshot-per-day architecture.

*Why it stayed hidden:* they passed. The fixture had a single day, so the wrong
invariant and the right one gave the same answer.

*Fix:* assert the real invariant — a key appears at most once *within* each
snapshot — by finding duplicate groups directly, so a failure names the offending
key and snapshot.

*Evidence:* they now pass while two snapshots exist, which the previous version
could not have done. This is the clearest case in the project of a green test
that was not a correct test.

---

### A child exit code was swallowed seven times

Across the repository, failures were converted into success by `$?` read after a
pipe, `|| true` on a critical path, an `sh -c` string ending in `echo`, and a
fallback that turned a parse failure into a confident zero.

*Why it stayed hidden:* the shapes look like defensive programming. A fallback
value reads as caution, not as a fabricated measurement.

*Fix, and what it uncovered:* removing these patterns exposed four real defects
that had been running silently — schemas that were never created while the
container exited zero, a Gold bootstrap that ran no jobs, a benchmark query that
recorded a timing for a query that never executed, and a seed generator
colliding with its own primary key.

*Evidence:* recorded as its own debt item with every instance listed, because
the durable fix is a static check for the pattern rather than another one-off
patch.

---

### Readiness measured a proxy instead of the contract

CI waited for a TCP port to open, then for an HTTP endpoint to answer. The
property that actually matters is that Trino can *use* the Iceberg catalog.

*Why it stayed hidden:* the workflow failed as a bare timeout that named no
service, so four consecutive scheduled runs produced no usable signal.

*Fix:* one semantic gate — `SHOW SCHEMAS FROM iceberg` executed through Trino —
plus per-service readiness timings separated from image pull and build time.

*Evidence:* the measurements disproved the original hypothesis. Image
acquisition and PostgreSQL readiness were both far inside the budget that was
being blamed, so raising the timeout would have fixed nothing.

---

### The verifier could falsify its own provenance

The evidence generator recorded `git_dirty: false` whenever `--allow-dirty` was
passed. The flag gated nothing else; falsifying the record was its only effect.

*Why it stayed hidden:* it lived in the script whose purpose is to make claims
trustworthy, and it was written to make a local run convenient.

*Fix:* provenance always reports the truth. The flag survived one round as a
promote gate, then turned out to gate nothing there either — the `worktree_clean`
invariant already blocks a dirty tree — so it was removed. A dirty tree can be
measured (`--collect-only`), never promoted.

*Evidence:* a manifest built from a dirty tree pins a commit that does not
describe what was measured — the one fact that makes it irreproducible, and
exactly the fact the flag was erasing.

---

### Audit 2026-09-30 — five defects that every green check missed

A full audit against the original assignment found defects that no job log, test or
metric had surfaced. Each is now covered by a test that fails on the old code.

| Defect | Why nothing caught it | Fix | Guard |
|---|---|---|---|
| RFM scores inverted (inherited from the course template): `NTILE` gave the best customer 1, so "Champions" were the worst customers and campaign Upsell targeted them | Tests checked that segment *names* were valid, never the direction | Order worst-first so 5 = best, as the KPI dictionary defines | `tests/gold/test_rfm_scoring_direction.py` |
| CDC consolidation turned `date_of_birth`, `register_date`, `open_date`, `close_date`, `balance` into NULL: `col != ""` on a numeric column is NULL | Evidence showed only e-mail changes; no test ran `cast_columns` | `try_cast`, `timestamp_micros` | `tests/cdc/test_cdc_consolidation.py` |
| `{{ ds }}` is a UTC date; DAGs before and after 07:00 ICT got different `cob_dt`s, so scheduled dbt/DQ/PII runs could never see their Gold flag | All evidence came from manual triggers, where both dates match | One `cob_dt` definition (ICT, `conf` override) | Rendered with Airflow 2.10.0; `TestSingleCobDtDefinition` |
| 18/22 Bronze tables unpartitioned, so `overwritePartitions()` replaced the whole table: no product/branch history anywhere | The overwrite succeeds; only history disappears | Partition every Bronze table by `cob_dt`, refuse unpartitioned writes | `TestPartitionGuard` |
| product/branch were SCD1 although the assignment requires their history | — | SCD2 (hybrid Type 1 attributes, close missing keys, backfill guard) | `tests/silver/test_scd_type2.py` |

---

# Batch Pipeline

## Data Flow

```text
PostgreSQL
    ↓
Spark JDBC
    ↓
Bronze Batch
    ↓
Spark Transformations
    ↓
Silver Dimensions + Facts
    ↓
Spark Business Transformations
    ↓
Gold Analytics
    ↓
Trino / dbt
```

Batch ingestion is driven by reusable YAML configuration and Spark ETL jobs.

---

## Bronze Batch

The Bronze Batch layer stores source-aligned data ingested through PostgreSQL JDBC:
one full snapshot per `cob_dt` for 20 reference/dimension tables, and one **business day** per
`cob_dt` for the three transaction tables (ADR-0018: a daily run reads only that day's
transactions; a new stack backfills history once). **Every** Bronze table is partitioned by `cob_dt`.
`overwritePartitions()` on an unpartitioned table replaces the whole table — 18 of the
22 tables used to be unpartitioned, so each load erased the previous snapshots.
`write_to_iceberg()` now refuses to write a snapshot into a table not partitioned by
`cob_dt`; `make bronze-partition-migrate` evolves an existing stack once.

It provides a stable landing layer for:

- validation
- schema enforcement
- downstream transformation
- backfills
- reprocessing

```text
PostgreSQL
    ↓
Spark JDBC
    ↓
Bronze Batch
```

---

## Silver Analytical Model

The batch Silver layer contains:

- **12 dimensions**
  - 6 SCD Type 2
  - 6 SCD Type 1
- **6 fact tables**

### SCD Type 2

- `dim_customer`
- `dim_account`
- `dim_product`
- `dim_branch`
- `dim_merchant`
- `dim_store`

Hybrid Type 2 + Type 1: a change in a `tracked_columns` attribute closes the current
version and opens a new one; a change in any other attribute overwrites the current
version in place. A key that disappears from the full snapshot is closed
(`close_missing_keys`). Re-running an older `cob_dt` than the newest version is refused.
Facts and Gold join the version valid **at `cob_dt`**
(`cob_dt BETWEEN effective_from AND effective_to`), not `is_current = 1`, so a rerun
of an earlier date sees that date's dimensions.

### SCD Type 1

- `dim_card`
- `dim_employee`
- `dim_device`
- `dim_location`
- `dim_deposit`
- `dim_loan`

### Fact Tables

- `fact_txn_account`
- `fact_card_txn`
- `fact_online_transaction`
- `fact_crm_interaction`
- `fact_support_ticket`
- `fact_loan_payment`

Within one verified Silver snapshot the transaction facts hold:

```text
23,000 distinct curated transaction records
account 12,000 · card 6,000 · online 5,000
```

Counted as distinct `(domain, transaction_id)` pairs. The transaction facts use business-day partitions. The retired 4.6M estimate counted repeat observations across historical full snapshots.

---

## SCD Type 2 Semantics

SCD Type 2 preserves historical versions of business entities.

Example:

```text
customer_id = 1001

Version 1
segment = MASS
valid_from = Jan
valid_to = Jun

Version 2
segment = PRIORITY
valid_from = Jul
valid_to = current
```

This enables questions such as:

> What customer state was valid when a historical business event occurred?

In short:

```text
Silver SCD2
= What was true then?
```

---

# Gold Analytics

Gold is produced from the **batch Silver analytical model**.

Current portfolio baseline:

```text
19 historical Gold tables   (Spark, partitioned by cob_dt)
23 current-serving tables   (dbt via Trino, iceberg.serving.*)
```

The 8 `gold.*_current` CTAS tables and the Spark-only
`mart_customer_360_current` view were retired: the CTAS tables were created once
at initialization and never refreshed, and the Spark view was not visible to
Trino at all. Both are replaced by dbt-managed serving tables.

Representative outputs include:

- Customer 360
- RFM Segmentation
- Rule-Based Churn-Risk Scoring
- Customer Balance / AUM Analytics
- Cross-Sell Analytics
- Campaign Analytics
- Customer Product Summaries
- Customer Transaction Summaries
- Branch-Level Analytics

> Gold remains batch-derived in the current architecture.

---

# CDC Pipeline

## Data Flow

```text
PostgreSQL WAL
    ↓
Debezium
    ↓
Kafka
    ↓
Spark Structured Streaming
    ↓
CDC Validation
   /             \
valid           invalid
  ↓                ↓
Bronze CDC         DLQ
  ↓
CDC Consolidation
  ↓
Silver Current
```

CDC provides a near-real-time change stream without repeatedly scanning entire PostgreSQL tables.

---

## CDC Components

[Seven-stream benchmark and recovery guide](docs/evidence/benchmarks/cdc-runtime.md) · 2 h 47 min of measured runtime, interrupted before the 24-hour target.

- PostgreSQL WAL
- Debezium 2.6
- 3 Debezium connectors
- 15 Debezium table topics (12 business and 3 heartbeat)
- Spark Structured Streaming
- 7 main Bronze streams (6 Debezium and 1 QR producer) plus 1 isolated E2E stream
- CDC validation
- CDC Dead Letter Queue
- Config-driven Silver Current consolidation

---

# Bronze CDC

Bronze CDC preserves source changes as **append-only change history**.

Representative datasets:

- `core_customer_cdc`
- `core_account_cdc`
- `core_transaction_cdc`
- `card_account_cdc`
- `card_transaction_cdc`
- `online_transaction_cdc`

CDC records retain:

- normalized CDC operation (`INSERT` / `UPDATE` / `DELETE` / `SNAPSHOT`)
- event timestamp (epoch ms and derived timestamp)
- Spark batch ID
- ingestion timestamp
- Kafka topic, partition and offset on the valid-event path

Kafka coordinates are retained in Bronze so replay and audit can identify the
source topic and exact partition/offset of each accepted event. DLQ rows retain
the same coordinates plus the raw payload for triage.

The current consolidation ordering remains timestamp → Spark batch ID → Kafka
offset. Offset-level replay orchestration and partition-aware checkpoints remain
future hardening work; storing the coordinates is the prerequisite, not a claim
that the whole platform has global exactly-once semantics.

### Change Operations

```text
SNAPSHOT
INSERT
UPDATE
DELETE
```

Example:

```text
customer_id = 1001

09:00 SNAPSHOT email=a@example.com
10:00 UPDATE   email=b@example.com
11:00 UPDATE   email=c@example.com
```

All events remain available in Bronze CDC.

> **Bronze CDC = audit + replay boundary**

---

# CDC Current-State Consolidation

Selected CDC entities are incrementally consolidated into Silver latest-state representations.

```text
bronze.core_customer_cdc
        ↓
cdc_consolidation.py
        ↓
silver.dim_customer_current
```

```text
bronze.core_account_cdc
        ↓
cdc_consolidation.py
        ↓
silver.dim_account_current
```

The same generic engine is reused with different YAML configurations.

---

## Consolidation Responsibilities

The engine performs:

- incremental CDC reads
- business-key deduplication
- persisted progress tracking per target table (Iceberg snapshot ID)
- INSERT handling
- UPDATE handling
- DELETE handling
- SNAPSHOT handling
- idempotent Iceberg MERGE
- restart-safe reprocessing

---

## Main consolidation targets

| Bronze CDC source | Silver Current target | Rows recorded on 2026-11-23 |
| --- | --- | ---: |
| `bronze.core_customer_cdc` | `silver.dim_customer_current` | 0 |
| `bronze.core_account_cdc` | `silver.dim_account_current` | 0 |
| `bronze.online_transaction_cdc` | `silver.fact_online_transaction_current` | Unmeasured |

Current-state semantics:

```text
1 business key
      ↓
1 latest row
```

In short:

```text
Silver Current
= What is true now?
```

---

# Silver SCD2 vs Silver Current

The two representations intentionally serve different requirements.

| Property              | Silver SCD2           | Silver Current            |
| --------------------- | --------------------- | ------------------------- |
| Source path           | Batch                 | CDC                       |
| Purpose               | Historical analytics  | Latest consolidated state |
| Rows per business key | Multiple versions     | One                       |
| History               | Preserved             | Latest state only         |
| Freshness             | Batch-cycle dependent | CDC-derived               |
| Example               | `dim_customer`        | `dim_customer_current`    |
| Main question         | What was true then?   | What is true now?         |

Example:

### SCD Type 2

```text
customer_sk | customer_id | segment  | valid_from | valid_to | current
------------|-------------|----------|------------|----------|--------
SK01        | 1001        | MASS     | Jan        | Jun      | 0
SK02        | 1001        | PRIORITY | Jul        | NULL     | 1
```

### Silver Current

```text
customer_id | segment
------------|---------
1001        | PRIORITY
```

Both are derived representations.

PostgreSQL remains the operational source of truth.

---

# Watermark & Restart Recovery

CDC consolidation separates **progress** from **ordering**:

```text
progress : last Iceberg snapshot of the Bronze CDC table already merged
           (meta.cdc_watermark.last_snapshot_id, per target table)
ordering : (__cdc_timestamp_ms, __spark_batch_id)
```

Each run pins one end snapshot and reads exactly the appends in
`(watermark, end]` — every action of the run (count, MERGE, watermark update) sees
the same window. Bronze CDC is append-only, so "unprocessed events" are exactly the
appends after the last processed snapshot. If that snapshot was expired, the run
falls back to a full read at `end`, which is safe because of the MERGE ordering guard.

The earlier watermark was `(max __cdc_timestamp_ms, max __spark_batch_id)`, re-read
the live table at every action, and had two gaps: an event landing in Bronze late with
a smaller timestamp was skipped forever, and events appended between the MERGE and the
watermark computation were counted as processed without being merged (2026-09-30 audit).

The MERGE applies an event only when it is not older than the stored state
(`s.__cdc_timestamp_ms >= t.__cdc_timestamp_ms`), so a late or replayed event cannot
move the current state backwards.

### Watermark Benefits

- incremental processing
- restart recovery
- reduced rescanning
- replay-safe failure handling

### Current limitation — stated plainly

Progress is tracked per Iceberg table. Bronze stores Kafka partition and offset for valid events. Within each run, Spark orders changes by CDC timestamp, Spark batch ID and Kafka offset. Offsets only order records within a partition. The evidence manifest tracks this explicitly:

```yaml
consolidation_watermark:
  implementation: iceberg_snapshot_id
  event_ordering: cdc_timestamp_ms_then_spark_batch_id_then_kafka_offset
  partition_aware: false
  kafka_offsets_persisted_in_valid_bronze: true
```

---

## Failure Recovery

[PostgreSQL day rollover benchmark](docs/evidence/benchmarks/serving-rollover-2300k.md) compares transactional DELETE and COPY with full reconciliation across seven days for the Fraud and AML mirrors.

[Daily demo generator](docs/DAILY_DEMO.md) adds one ICT business day at a time, with replay protection in PostgreSQL and a separate QR stream. It also publishes simulated SFTP settlements. See [daily operations](docs/DAILY_OPERATIONS.md) for deadlines, observability and vacuum tuning.

[Docker backup and disaster recovery](docs/DISASTER_RECOVERY.md) covers isolated restore drills, checksum verification and recovery metrics.

[PostgreSQL HA and CDC failover](docs/POSTGRES_HA.md) covers synchronous replication, point-in-time recovery and post-promotion validation in an isolated environment.

[Kafka broker failure drill](docs/KAFKA_HA.md) covers replication, leader election and end-to-end CDC verification for all seven streams.

[Distributed MinIO and Iceberg recovery](docs/MINIO_HA.md) covers the four-node storage drill, write quorum, healing and snapshot rollback.

[Combined recovery drill](docs/CHAOS_DRILL.md) measures CDC recovery and time to restore redundancy after losing a PostgreSQL primary, Kafka broker and MinIO node together.

[Governed reporting](docs/GOVERNED_REPORTING.md) covers branch and risk access, column restrictions, auditing and paired PostgreSQL/Trino benchmarks.

[PostgreSQL TLS and encrypted exports](docs/ENCRYPTION_COMPLIANCE.md) covers certificate renewal, audit collection, retention review and the 2.3M-row benchmark.

[Airflow HA drill](docs/AIRFLOW_HA.md) exercises dual schedulers, Celery workers, Redis interruption and webserver routing on an isolated restore.

[Spark ETL benchmarks](docs/ETL_PERFORMANCE.md) compare Airflow runs on 2.3M transactions and stress-test Silver and Gold on the seven-day fixture.

[Airflow ingestion and Serving benchmarks](docs/AIRFLOW_IO.md) cover grouped JDBC reads, PostgreSQL publication, retries after partial writes and a full historical backfill.

[Spark worker memory benchmarks](docs/SPARK_MEMORY.md) compare the default and compact Airflow profiles on a daily replay and a 435-day backfill.

[Docker CDC recovery guide (Vietnamese)](docs/CDC_RUNTIME.md) covers broker volume migration, checkpoint recovery for seven queries and Airflow scheduling.

Processing order:

```text
Read CDC
    ↓
Deduplicate
    ↓
MERGE Silver Current
    ↓
Successful?
    ↓
Advance Watermark
```

Consider:

```text
Silver MERGE succeeds
        ↓
process crashes
        ↓
watermark not updated
```

After restart:

```text
old watermark
    ↓
same events read again
    ↓
idempotent MERGE
    ↓
same final Silver state
    ↓
watermark advances
```

The system therefore supports:

> **checkpointed, replay-safe, idempotent processing**

It does **not** claim end-to-end exactly-once semantics.

---

# CDC Freshness Verification

Five local runtime trials measured the time from a PostgreSQL source change until the resulting state became visible in Silver Current.

**Methodology**

```text
t0 = PostgreSQL COMMIT of an UPDATE to core_banking.customer
t1 = the new value is readable in silver.dim_customer_current, queried via Trino
freshness = t1 - t0
```

`t1` is deliberately taken at the consumer-facing table through the query
engine, not at Kafka or Bronze arrival. The measurement therefore includes the
wait for the next scheduled consolidation run.

**Phase sampling.** Consolidation runs on `*/10 * * * *`, so freshness is
dominated by *where in the 600s window the commit lands*. Running trials
back to back does not sample that offset randomly: each trial finishes the
instant a consolidation run completes, so the next trial commits at offset ~0
and waits nearly a full window. Measured that way the series locks onto the
ceiling — observed directly as 355s, 596s, 599s against a 600s cadence. Trials
below are therefore separated by a uniform random sleep over `[0, cadence)`,
which restores the offset distribution a real source change would see.

|      Trial | Source → Silver |
| ---------: | --------------: |
|          1 |          546.9s |
|          2 |           65.9s |
|          3 |          409.8s |
|          4 |          255.0s |
|          5 |          576.2s |
| **Median** |      **409.8s** |

Summary:

```text
Trials  : 5 (all observed, none timed out)
Range   : 65.9–576.2 seconds
Median  : 409.8 seconds
Cadence : 600 seconds (*/10 * * * *)
```

> **Measured local PostgreSQL-to-Silver-Current CDC freshness: median 409.8s
> across 5 trials (range 65.9–576.2s) at a 600s consolidation cadence.**

This is a local verification benchmark, not a production SLA. Latency here is a
scheduling choice, not a pipeline limit: the consolidation job itself completes
in roughly 30 seconds, so a shorter cadence — or event-driven triggering —
moves the number, and the measurement would have to be repeated.

**Why this is not comparable to the `v1.0` figure.** `v1.0` reported a 49.8s
median. That measurement ran consolidation by hand immediately after the source
`UPDATE`, so it timed *processing* and excluded scheduling entirely. It also
predates the discovery that `cdc_consolidation_pipeline` submitted Spark from
inside the Airflow container, which carries no Iceberg jars — consolidation had
never actually run from Airflow, so the deployed cadence was never part of the
number. The two figures answer different questions; the older one is retained in
the evidence manifest under `superseded_claim`.

Evidence:

**[docs/evidence/p1-cdc-consolidation/](docs/evidence/p1-cdc-consolidation)**

---

# Dead Letter Queue

Malformed CDC events are isolated instead of failing the entire micro-batch.

```text
Kafka Events
     ↓
Validation
   /          \
valid        invalid
  ↓             ↓
Bronze CDC     CDC DLQ
```

## Validation Criteria

1. `__op` exists and is one of `c`, `u`, `d`, `r`
2. `__ts_ms` is numeric / parseable
3. payload is non-null

---

## DLQ Metadata

The Iceberg `cdc_dead_letter` table stores fields such as:

- `source_topic`
- `entity`
- `raw_payload`
- `error_type`
- `error_message`
- `event_timestamp`
- `kafka_partition`
- `kafka_offset`
- `kafka_timestamp`
- `failed_at`
- `spark_batch_id`

---

## Runtime Verification

Test input:

```text
5 valid events
2 invalid events
```

Result:

```text
5 valid   → Bronze CDC ✅
2 invalid → CDC DLQ    ✅
Streaming job completed without crash ✅
```

Verified invalid examples:

```text
__op is null
Unknown __op = x
```

---

# Medallion Data Model

## Bronze

| Type  | Count | Description                 |
| ----- | ----: | --------------------------- |
| Batch |    23 | Declared source-aligned batch ingestion tables |
| CDC   |     8 | Declared append-only change-history tables      |

## Silver

| Type              | Count | Description                                       |
| ----------------- | ----: | ------------------------------------------------- |
| SCD Type 2        |     6 | Declared Silver dimension configurations          |
| SCD Type 1        |     6 | Card, employee, device, location, deposit, loan  |
| Facts             |     6 | Transactional, interaction and loan-payment facts |
| CDC Current-State |     4 | Declared CDC consolidation configurations         |

## Gold

| Type                   | Count | Description                                        |
| ---------------------- | ----: | -------------------------------------------------- |
| Historical Gold tables |    19 | Declared Spark-managed marts, partitioned by `cob_dt` |
| Current-serving model inventory | 23 | SQL models declared under `dbt/models/serving`; runtime table presence is tracked separately |

---

# Analytics Outputs

The Gold layer is organized around banking customer analytics.

---

## Customer 360

Customer 360 combines information such as:

- customer profile
- KYC context
- account portfolio
- card portfolio
- deposits and loans
- recent transaction behavior
- customer value indicators
- RFM segmentation
- churn-risk signals
- cross-sell indicators

It acts as a foundation for downstream customer analytics.

---

## RFM Segmentation

Behavioral segmentation based on:

- **Recency**
- **Frequency**
- **Monetary Value**

Representative segments include:

- Champions
- Loyal Customers
- Potential Loyalists
- At Risk
- New Customers
- Hibernating

The implementation uses transparent business rules rather than claiming an ML segmentation model.

---

## Rule-Based Churn-Risk Scoring

The project identifies customers with reduced transaction activity using explainable rules.

The implementation is intentionally described as:

```text
rule-based churn-risk scoring
```

rather than an ML churn prediction model.

---

## Customer Balance / AUM Analytics

Aggregates customer balance and financial-value indicators from the available portfolio datasets.

> The project uses a simplified AUM / customer-value representation and does not claim a complete wealth-management AUM calculation.

---

## Cross-Sell Analytics

Identifies product opportunities using signals such as:

- product ownership
- customer balances
- account portfolio
- transaction behavior

The current implementation is rule-based.

---

## Campaign Analytics

Supports analytics such as:

- target population
- response
- conversion
- revenue
- campaign cost
- ROI-oriented reporting

---

## Merchant QR/POS Analytics

The platform also answers the merchant-acquiring question a bank faces: *which merchants
are growing, which are at risk, and who qualifies for a working-capital offer?*

Gold models under [`code_etl/gold/`](code_etl/gold):

| Model | Grain | Answers |
| ----- | ----- | ------- |
| `merchant_daily_summary` | merchant × channel × currency × `cob_dt` | revenue, success count, average value, refund rate, peak hour |
| `merchant_ranking` | merchant × MCC × month | rank inside MCC, revenue, period-over-period growth |
| `region_monthly_summary` / `branch_monthly_summary` | region / branch × month | where revenue concentrates, which area grows fastest |
| `merchant_360` | merchant | scale, 30-day growth, cash-flow stability (`cash_flow_cv`), and rule-based `WORKING_CAPITAL_LOAN` / `SAVINGS` / `EXTRA_POS` hints |

The advisory column is **rule-based**, not a credit-scoring model — it is a candidate list
for a human relationship manager, not an approval decision.

The matching real-time surface is the Grafana dashboard
[`merchant-business.json`](docker/monitoring/grafana/dashboards/merchant-business.json),
which reads the PostgreSQL serving layer directly so a merchant sees money arrive in seconds
rather than waiting for the batch cycle.

---

## End-of-Day Reconciliation: Streaming must equal Batch

After the PostgreSQL mirror sync, Airflow checks the latest CDC completion flag and runs [end-to-end reconciliation](docs/evidence/benchmarks/reconciliation-23m.md). A mismatch blocks the success flag. This post-publication check does not undo the sync.

[Airflow E2E, incremental checks and recovery on 23M transactions](docs/evidence/benchmarks/airflow-incremental-reconciliation-23m.md).

A dashboard is only trustworthy if the streaming number and the batch number agree. The
platform treats that equality as a **gate**, not a report.

```text
Postgres source  ──┐
batch Silver     ──┼──► reconcile_merchant_transactions()
CDC current      ──┘         │
                             ├── PASS ──► task succeeds
                             └── FAIL ──► exit 1 ──► Airflow gate ──► alert
```

The cohort is explicit and is never widened silently:

```text
grain:    merchant_id × payment_channel × currency
channels: QR, POS only
rows:     status = 'SUCCESS'
date:     one ICT business date (cob_dt)
metrics:  success_count, gross_amount, refund_count
```

Implementation: [`reconcile_merchant_transactions()`](code_etl/shared/ops/eod_reconciliation.py)
compares three representations of the same cohort, invoked by
[`ops_eod_reconciliation_dag`](airflow/dags/ops/ops_eod_reconciliation_dag.py) with
`--merchant-eod`. Default tolerance is `0.0`, so any difference fails.

`scripts/verify_merchant_eod_reconciliation.py` is the read-only verifier used during
development and for evidence collection.

### What the runtime evidence proves — and what it does not

| Claim | Status |
| ----- | ------ |
| Three representations of one deterministic cohort agree (count, gross, refund) | ✅ 9/9 PASS on an isolated stack |
| A controlled batch amount mismatch makes the verifier exit non-zero | ✅ exit 1, then restored to exit 0 |
| CDC consolidates the fixture to one current row per transaction key | ✅ |
| Cohort-wide agreement on a real production-sized business date | ❌ not claimed |
| Settlement aggregate agrees with the transaction aggregate (`merchant_id × currency`) | ✅ Isolated PASS, exit 0 |
| Settlement mismatch fails closed | ✅ `GROSS_AMOUNT_MISMATCH` etc. covered by tests; verifier exits 1 |
| Settlement over real SFTP transport | ❌ fixture seeded directly in isolated Postgres |
| Refund and fee allocation reconciled per transaction | ❌ settlement feed carries no such key |
| Oracle as a live reference source | ❌ mock/reference config only |
| Reporting at **store** grain | ❌ transactions carry `merchant_id`, not `store_id` |

The isolated run uses [`docker/docker-compose.e2e-merchant.yml`](docker/docker-compose.e2e-merchant.yml):
its own Postgres, topic, connector, sink, warehouse, catalog and checkpoint prefix, so a
fixture edit cannot contaminate the shared stack. Full evidence:
[`td22-merchant-eod-three-way.md`](docs/evidence/td22-merchant-eod-three-way.md) and
[`td22-merchant-settlement-reconciliation.md`](docs/evidence/td22-merchant-settlement-reconciliation.md),
decision record: [TD-22](docs/05-quality/technical-debt.md#td-22--isolated-merchant-eod-three-way-runtime-verification).

### Settlement reconciliation

The settlement population is reconciled separately, at
`merchant_id × settlement_date × currency` — the feed is aggregate and carries no
transaction key, so transaction-level matching is deliberately not claimed.

```text
contract:  docs/04-operations/merchant_settlement_reconciliation.yml
engine:    code_etl/shared/ops/merchant_settlement_reconciliation.py
EOD flag:  eod_reconciliation.py --merchant-settlement
DAG task:  reconcile_merchant_settlement (after bronze_sftp_files_dag)
verifier:  scripts/verify_merchant_settlement_reconciliation.py
```

Outcomes are fail-closed: `MISSING_SETTLEMENT`, `MISSING_TRANSACTION`,
`GROSS_AMOUNT_MISMATCH`, `TXN_COUNT_MISMATCH`, `DUPLICATE_SETTLEMENT_KEY`.

> An earlier run against the shared stack returned **FAIL** with three mismatched snapshots.
> It is kept as diagnostic evidence, not presented as a data-quality failure of the platform.
> Publishing only the passing run would be the exact over-claiming this project is trying to avoid.

---

# Serving & Analytics

## Ownership boundary

Spark owns the Bronze, Silver, and historical Gold transformation layers. dbt,
executed through Trino, publishes the current-serving layer as materialized
Iceberg tables for downstream consumers.

```text
Spark
│
├── Bronze
├── Silver
└── Historical Gold (19 tables, partitioned by cob_dt)
          │
          ▼
      dbt via Trino
          │
          ▼
Current Serving Layer (23 materialized Iceberg tables)
          │
          ├── Trino
          └── SQL consumers
```

This boundary matters because objects created by one engine are not
automatically usable by another. Serving objects are created by the engine that
actually serves them.

---

## Trino

Interactive SQL access to Iceberg. Trino is the query engine: dbt and the SQL
examples in this README go through it.

The Trino catalog is named `iceberg` (Trino derives the catalog name from
`docker/init_trino/catalog/iceberg.properties`). Spark addresses the same
warehouse as `lakehouse`. Same data, two engine-local names.

---

## dbt

dbt acts as the **serving publisher**, not the primary transformation engine.
Historical analytical transformations remain in Spark Gold, while dbt
materializes 23 current-serving tables through Trino for a requested `cob_dt`.

```text
23 dbt serving models  →  iceberg.serving.*
```

Serving models are `materialized: table`, not views: the Trino Iceberg REST
catalog does not support `createView`. Freshness therefore comes from the
orchestration schedule, not from view semantics — the serving DAG rebuilds them
per `cob_dt` alongside Gold.

Each model filters on an explicit `cob_dt` passed as a dbt var rather than
`MAX(cob_dt)`. `MAX` would silently serve yesterday's snapshot whenever today's
pipeline failed; an explicit date makes a missing snapshot a build failure
instead of stale data.

```text
GOLD_COMPLETE(cob_dt)
        ↓
Airflow serving DAG
        ↓
dbt build --select serving --vars cob_dt
        ↓
snapshot + grain tests
        ↓
SERVING_COMPLETE(cob_dt)
```

`dbt build` — not `dbt run` — so model creation and tests are one gate. Tests
assert one row per customer, exactly one `cob_dt` per serving table, and that
the served `cob_dt` equals the requested one.

---

# Governance & Security

Governance is implemented as a cross-cutting platform capability.

---

## Data Contracts

```text
34 YAML data contracts
```

Contracts define expectations including schema, field constraints, ownership,
quality rules and freshness expectations. `ops_contract_validation_dag` checks them
daily at 09:00 for the day's `cob_dt`, **after** Silver, Gold and serving have been
published — contracts are detective, not a gate between layers. The only checks that
stop a write are the fail-loud guards inside the Gold job and the dbt serving tests.

Two further controls sit alongside them and are worth naming, because they are
the ones that catch drift rather than validate a declaration:

- **Schema drift** — `governance/schema_drift.py` compares a table's live schema
  against its contract and classifies each change as added column, removed
  column or type change. The daily `ops_schema_drift_dag` runs it as a safety
  check. Detecting a removed column after Gold has published is too late, which
  is why the roadmap tracks giving drift the same blocking authority that
  `assert_source_snapshots()` already has at the partition level.
- **Reconciliation** — `code_etl/cdc/reconcile_cdc.py` compares source row counts
  with Bronze CDC row counts per captured table (against expected seed volumes). It
  does not yet compare CDC current state with the batch SCD2 view.

---

## Data Quality

```text
9 data-quality check types
```

Row-count, null, uniqueness, range, referential-integrity, anomaly, freshness
and schema-drift checks, plus a custom predicate where a rule needs one.

Data quality here is **detective, not preventive**: the checks report what
already reached Silver, Gold and serving — they do not stop it being written.
The only preventive mechanism is the two fail-loud guards inside the Gold jobs,
which run before the write. Which invariants each check type does and does not
cover, and the timeline gap this creates, is in
[docs/05-quality/DATA_QUALITY.md](docs/05-quality/DATA_QUALITY.md).

---

## OpenMetadata

OpenMetadata 1.5.6 runs healthy and serves the catalog UI on port 8585.

Catalog population is a separate ingestion step that has **not been re-verified**
after the last stack recreate: the `table_entity` count is currently 0 — a known
limitation, not a claimed metric. Table-level lineage is not sent to OpenMetadata:
`ops_lineage_dag` writes the edges Silver/Gold jobs declare to
`opslakehouse.lineage_log` (74 per run), and runs only when triggered by hand
(RUNBOOK §6, TD-13).

Capabilities include:

- searchable data catalog
- technical metadata
- lineage
- ownership
- glossary / business metadata

---

## Security Controls

Portfolio security/governance patterns include:

- RBAC
- column masking
- PII classification and controls
- audit trails

These demonstrate governance patterns without claiming full banking regulatory compliance.

---

# Orchestration

Apache Airflow coordinates scheduled and job-oriented workflows.

```text
Apache Airflow
23 DAGs loaded (zero import errors)
```

Representative responsibilities:

- Bronze ingestion
- Silver transformations
- Gold transformations
- CDC consolidation
- dbt jobs
- Data Quality
- Iceberg maintenance
- supporting operational workflows

Example batch schedule:

| Time         | Workflow    | Description                           |
| ------------ | ----------- | ------------------------------------- |
| 02:00        | Bronze      | PostgreSQL batch ingestion            |
| 04:00        | Silver      | Clean, conform, SCD / fact processing |
| 06:00        | Gold        | Build analytical marts                |
| 07:00        | dbt         | Gold models and tests                 |
| 08:00        | Ops         | Data Quality / governance workflows   |
| Sunday 03:00 | Maintenance | Iceberg cleanup and optimization      |

## Cross-DAG contract

Downstream DAGs depend on a **data-level completion flag**, not on a producer
DAG name:

```text
Gold producer DAG(s)
        ↓
GOLD_COMPLETE(cob_dt)        ← written only after every Gold job succeeds
        ↓
serving publisher DAG        ← waits for the flag for the SAME cob_dt
        ↓
dbt build --select serving --vars cob_dt
        ↓
serving snapshot + grain tests
        ↓
SERVING_COMPLETE(cob_dt)
```

The serving DAG waits for a `GOLD_COMPLETE` flag for the same `cob_dt`. Only
after `dbt build` and the serving tests succeed is `SERVING_COMPLETE` recorded.
Both failure paths are enforced rather than assumed:

```text
no GOLD_COMPLETE for cob_dt   → serving publisher does not run
dbt serving build fails       → no SERVING_COMPLETE
```

Using a flag rather than a sensor on `gold_mart360_dag` keeps consumers
decoupled from producer topology: if Gold is later split across several DAGs,
only the final producer writes the flag and no consumer changes.

### One `cob_dt` for every DAG

Every DAG takes its `cob_dt` from `airflow/plugins/cob_dt.py`:
`dag_run.conf["cob_dt"]` when given (manual runs, backfills), otherwise the
**ICT date of `data_interval_start`** — the business day that just ended, identical
for every daily DAG regardless of its hour.

The DAGs used `{{ ds }}`, which is the **UTC** date of the logical date. With schedules
in ICT, 07:00 ICT is 00:00 UTC: rendered with Airflow 2.10.0 for the runs of
2026-09-30, Bronze/Silver/Gold (02:00–06:00) got `2026-09-28` while dbt, DQ, PII and
contract DAGs (07:00–09:00) got `2026-09-29` — so every scheduled serving publish waited
for a `GOLD_COMPLETE` that did not exist yet. After the fix, all 13 daily-scheduled DAGs render
the same `cob_dt` (`2026-09-29`), and `--conf '{"cob_dt": …}'` overrides it for all of them.

> Airflow orchestrates jobs.  
> Spark Structured Streaming processes the continuous Kafka stream.

---

# Time Semantics

```text
Storage / engine timezone : UTC
Business timezone         : Asia/Ho_Chi_Minh
Processing date           : explicit cob_dt
Business date             : explicitly derived from UTC timestamps
```

Spark is enforced to run with a UTC session timezone. Banking calendar dates are
explicitly derived in `Asia/Ho_Chi_Minh`; they do not rely on an implicit local
Spark session.

```sql
-- Spark
CAST(from_utc_timestamp(txn_date, 'Asia/Ho_Chi_Minh') AS DATE)

-- Trino
CAST(txn_date AT TIME ZONE 'Asia/Ho_Chi_Minh' AS DATE)
```

Timestamps are never bulk-converted to local time — they stay UTC instants.
Only calendar dates and months are derived. `cob_dt` is an orchestration date
and is independent of both.

Because Spark `TIMESTAMP` is an instant and `CAST(... AS DATE)` renders it in the
session timezone, the derivation above is only correct under a UTC session.
That precondition is enforced at runtime by `assert_utc_session()` rather than
assumed, so a misconfigured session fails loudly instead of silently shifting
every daily metric. Details and measurements:
[`docs/evidence/`](docs/evidence).

---

# Observability

The project includes lightweight CDC freshness observability.

```text
Silver Current / Trino
        ↓
CDC Freshness Exporter
        ↓
Prometheus
        ↓
Grafana
```

---

## CDC Freshness Exporter

A custom Python HTTP exporter queries Trino and exposes Prometheus-compatible metrics.

| Metric                               | Description                                  |
| ------------------------------------ | -------------------------------------------- |
| `cdc_freshness_seconds{table="..."}` | Age of latest consolidated CDC-derived state |
| `cdc_row_count{table="..."}`         | Current-state table row count                |
| `cdc_recent_events`                  | Recent Bronze CDC activity                   |
| `exporter_up`                        | Trino / exporter reachability                |

Prometheus scrape interval:

```text
15 seconds
```

---

## Grafana Dashboard

The CDC dashboard includes eight panels.

|   # | Panel                       |
| --: | --------------------------- |
|   1 | Trino Up / Down             |
|   2 | Customer Current-State Rows |
|   3 | Account Current-State Rows  |
|   4 | Recent CDC Events           |
|   5 | CDC Freshness Over Time     |
|   6 | Customer Freshness Now      |
|   7 | Account Freshness Now       |
|   8 | Row Count Over Time         |

Freshness threshold:

```text
3600 seconds = 1 hour
```

Crossing the threshold indicates **stale CDC-derived data requiring investigation**.

It does not by itself prove the pipeline has failed, because the source may simply have had no recent events.

A stronger production implementation could additionally monitor:

```text
latest Bronze event time
-
latest Silver processed event time
```

plus Kafka consumer lag.

Evidence:

**[docs/evidence/p2-observability/](docs/evidence/p2-observability)**

---

# CI/CD & Testing

GitHub Actions provides automated validation.

```text
Developer
    ↓
GitHub
    ↓
GitHub Actions
    ↓
Tests / Validation
    ↓
Docker Build / Deployment
```

Workflow categories include:

- CI / lint / unit tests
- integration tests
- performance / benchmark validation

Verified baseline:

```text
1,518 automated tests
```

covering areas such as:

- ETL
- transformation logic
- Data Quality
- governance
- pipeline behavior

---

# Demo

The authoritative end-to-end walkthrough — what, why, exact command, expected result,
verification and talking points for every step — is:

**[DEMO_GUIDE.md](DEMO_GUIDE.md)**

Typical demo flow:

```text
Architecture
    ↓
Docker Services
    ↓
PostgreSQL UPDATE
    ↓
Kafka CDC Event
    ↓
Bronze CDC
    ↓
Silver Current
    ↓
Silver / Gold Analytics
    ↓
Airflow
    ↓
OpenMetadata
    ↓
SQL consumers
```

Runtime evidence:

**[docs/evidence/](docs/evidence)**

---

# Quick Query Examples

Trino accepts only HTTPS with a password (ADR-0016); inside the container the CLI user
`trino` reads `TRINO_PASSWORD` from `secrets/trino/env/trino-server.env`. The catalog
is `iceberg` (Spark calls the same warehouse `lakehouse`).

```bash
TQ() { docker exec -i banking-trino trino --server https://localhost:8443 \
        --truststore-path /etc/trino/secrets/trino.pem --user trino --password \
        --catalog iceberg --execute "$1"; }
```

## Customer 360 — current serving, 1 row per customer

```bash
TQ "SELECT COUNT(*), COUNT(DISTINCT customer_id), MIN(cob_dt), MAX(cob_dt)
    FROM serving.mart_customer_360_current"
```

## RFM distribution

```bash
TQ "SELECT rfm_segment, COUNT(*) AS customers, ROUND(AVG(monetary), 0) AS avg_monetary
    FROM serving.rfm_segment_current GROUP BY rfm_segment ORDER BY avg_monetary DESC"
```

## Silver Current customer

```bash
TQ "SELECT customer_id, email, date_of_birth, __cdc_operation, __cdc_timestamp_ms
    FROM silver.dim_customer_current WHERE customer_id = 1001"
```

---

# How to Run

## Prerequisites

Recommended local environment:

- Docker Desktop
- 16 GB RAM or more
- Git
- Python 3.10+ (the Spark worker runs 3.10; CI tests on 3.10)

Because the platform runs multiple services locally, sufficient Docker memory allocation is recommended.

---

## Quick Start

```bash
# Clone repository
git clone https://github.com/minzi03/banking_data_platform.git
cd banking_data_platform

# Configure environment — then replace every CHANGE_ME in docker/.env
cp docker/.env.example docker/.env

# Generate Trino secrets (docker/secrets/trino/, gitignored) and start the stack.
# `make up` refuses to start without docker/.env; compose needs the secrets.
make up                        # Windows without python3: make PYTHON="py -3" up

# Seed the source for the cob_dt you will load
make seed AS_OF=2026-09-29
```

`--as-of` anchors the generated timeline: the newest transaction falls on that date.
Load a `cob_dt` far from the one you seeded for, and 30-day KPIs go to zero (TD-16).

Then run the batch chain for that `cob_dt` (every DAG reads `dag_run.conf["cob_dt"]`):

```bash
docker exec banking-airflow-scheduler airflow variables set pii_hash_salt "$(openssl rand -hex 32)"
for d in bronze_core_banking_dag bronze_card_crm_dag bronze_digital_banking_dag \
         silver_all_dag gold_all_dag dbt_serving_publish; do
  docker exec banking-airflow-scheduler airflow dags unpause $d
  docker exec banking-airflow-scheduler airflow dags trigger $d --conf '{"cob_dt": "2026-09-29"}'
done
```

The full walkthrough, with verification queries, is **[DEMO_GUIDE.md](DEMO_GUIDE.md)**.
A stack created before every Bronze table was partitioned by `cob_dt` needs
`make bronze-partition-migrate` once (Bronze jobs refuse to write until it runs).

---

# Service Endpoints

| Service                  | URL / Address                 | Role                             |
| ------------------------ | ----------------------------- | -------------------------------- |
| Airflow                  | http://localhost:8080         | Workflow orchestration           |
| MinIO Console            | http://localhost:9001         | Object storage UI                |
| Spark Master UI          | http://localhost:9090         | Spark cluster UI                 |
| Spark Worker UI          | http://localhost:9091         | Spark worker UI                  |
| Kafka UI                 | http://localhost:8089         | Kafka inspection                 |
| Kafka Connect / Debezium | http://localhost:8083         | CDC connector API                |
| Trino                    | https://localhost:8453        | SQL query engine (HTTPS + password; plain HTTP on 8085 answers 403) |
| Iceberg REST Catalog     | http://localhost:8181         | Iceberg catalog                  |
| OpenMetadata             | http://localhost:8585         | Catalog / lineage                |
| Streamlit                | http://localhost:8501         | Dashboard code, not runtime-verified — see TD-7 |
| Prometheus               | http://localhost:9095         | Metrics                          |
| Grafana                  | http://localhost:3000         | Monitoring dashboard             |
| Freshness Exporter       | http://localhost:9119/metrics | Prometheus metrics               |
| PostgreSQL               | localhost:5432                | Source database                  |
| Kafka                    | localhost:9092                | Event streaming                  |

Local development credentials are configured through:

```text
docker/.env
```

Development defaults should not be reused in a real production environment.

---

# Production Readiness Checklist

A portfolio project is judged on whether it behaves like production, not on whether it runs. This table maps each production concern to **where it is enforced in this repo** — every row is verifiable, not aspirational.

| Concern | How it is enforced | Where |
|---|---|---|
| Batch idempotency | `overwritePartitions` by `cob_dt`; re-run produces no duplicates | `code_etl/{bronze,silver,gold}/`, ADR-0007 |
| Incremental loading | Partition-range reads; three transaction facts load incrementally | ADR-0018 |
| CDC event ordering | Order by `(timestamp_ms, batch_id)`; late events handled | ADR-0010 |
| Streaming dedup | Dedup by key within the consolidation window | `code_etl/cdc/` |
| Restart without loss/dup | State rebuilt from Bronze + watermarks, not from in-memory state | README §Watermark & Restart Recovery |
| Data quality gates | Contract validation + DQ tasks as DAG gates; Gold does not publish on failure | `airflow/dags/ops/ops_data_quality_dag.py`, `ops_contract_validation_dag.py` |
| Schema drift | Additive vs breaking classification, checked in the pipeline | `airflow/dags/ops/ops_schema_drift_dag.py` |
| Reconciliation (source ↔ topic ↔ Bronze) | Read-only gate; exits non-zero on invariant violation | `code_etl/cdc/reconcile_cdc.py` |
| End-of-day reconciliation (streaming vs batch + balance control total) | Counts and balance tie-out per `cob_dt`; FAIL stops the DAG | `code_etl/shared/ops/eod_reconciliation.py` |
| [Daily serving sync](docs/evidence/benchmarks/serving-incremental-23m.md) (Iceberg → PostgreSQL) · [Seven-day recovery benchmark](docs/evidence/benchmarks/recovery-week-23m.md) | Snapshot diff with PostgreSQL 15 COPY and MERGE, atomic per table | `code_etl/serving/sync_postgres.py`, ADR-0019 |
| PII masking | Merchant/customer name & phone masked before Gold; daily DAG | `airflow/dags/ops/ops_pii_masking_daily_dag.py` |
| Lineage & catalogue | OpenMetadata lineage + glossary; evidence manifest | `openmetadata/`, `code_etl/shared/ops/lineage_tracker.py` |
| Iceberg maintenance | Weekly compaction and manifest rewrite, explicit cleanup via [runbook](docs/evidence/benchmarks/iceberg-trino-23m.md) | `airflow/dags/ops/ops_maintenance_weekly_dag.py` |
| Failure isolation | Dead Letter Queue for malformed CDC events | README §Dead Letter Queue, ADR-0010 |
| Observability | Freshness exporter + Prometheus + Grafana + Alertmanager | `docker/monitoring/`, README §Observability |
| CI/CD | Lint, unit tests, security scan, Trino integration test | `.github/workflows/`, `scripts/lint.sh` |

Merchant reconciliation runs separately at 22:00 ICT. The scheduled PostgreSQL sync waits for `SERVING_COMPLETE` and mirrors 21 configured tables. Its daily cadence does not guarantee real-time freshness.

---

# Current Limitations

This repository demonstrates production-oriented data engineering patterns but intentionally remains a local portfolio environment.

Current boundaries include:

- Spark runs as a small local cluster rather than a large distributed deployment.
- Kafka is not deployed as a production HA multi-broker cluster.
- Airflow uses a local production-like configuration rather than distributed HA.
- CDC consolidation currently targets **customer**, **account** and **online transaction**.
- Other CDC datasets remain append-only Bronze history.
- Gold analytics remain batch-derived.
- Churn-risk logic is rule-based rather than an ML prediction model.
- Customer Balance / AUM analytics use a simplified portfolio representation.
- Observability is intentionally lightweight.
- The freshness metric primarily measures data age rather than complete source-to-target processing lag.
- CDC current-state freshness is bounded by the consolidation cron (`*/10`), not by processing time; there is no event-driven trigger from streaming ingestion to consolidation.
- The platform does not claim end-to-end exactly-once semantics.
- A CDC key that was deleted and then receives an older, late event is re-inserted: Silver Current keeps no tombstones.
- The 2026-09-30 fixes were run on the local Docker stack along the upgrade path (existing data) and, from a fresh stack, by the CI Trino Integration job. OpenMetadata, Superset/Streamlit and the ML DAG were not run (TD-20).
- `ops_ml_churn_dag` is manual and needs `ml/requirements.txt` on the Spark worker. The non-functional `regulatory_reporting` and `dbt_seed` DAGs were removed (TD-20).
- Enterprise mTLS, KMS, Kubernetes, multi-region DR, and production on-call/SLO systems are outside the current portfolio scope.
- Merchant EOD reconciliation is proven on a deterministic isolated fixture, not on a production-sized business date (TD-22).
- Transactions carry `merchant_id` but no `store_id`, so merchant reports are not (yet) broken down by store.
- SFTP settlement ingestion exists, and settlement-to-transaction reconciliation is implemented at aggregate grain (`merchant_id × settlement_date × currency`). The isolated proof seeds settlement directly in Postgres instead of exercising SFTP transport, and refund/fee allocation are not reconciled (TD-22).
- Oracle is wired as a JDBC driver and reference configuration only; no Oracle instance runs in this environment.
- Merchant EOD failures currently fail the Airflow reconciliation gate; a Prometheus metric/alert for that gate is not yet implemented.

---

# Portfolio Baseline

Feature-frozen release:

**[`portfolio-v1.0`](https://github.com/minzi03/banking_data_platform/releases/tag/portfolio-v1.0)**

```text
P0 ✅ Portfolio Polish
P1 ✅ CDC Consolidation
P2 ✅ Basic Observability
P3 ✅ DLQ / Error Handling
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
FEATURE FREEZE
```

---

## P0 — Portfolio Polish ✅

- architecture documentation
- architecture image
- README
- 5-minute demo
- interview talking points
- runtime evidence

---

## P1 — CDC Consolidation ✅

- Bronze CDC → Silver Current for customer, account and online transaction
- generic YAML-configured consolidation engine
- persisted watermarks (timestamp + Spark batch id)
- business-key deduplication
- INSERT / UPDATE / DELETE handling
- restart-safe processing
- idempotent Iceberg MERGE
- measured local source-to-Silver freshness: median 409.8s at a 600s cadence

---

## P2 — Basic Observability ✅

- custom CDC freshness exporter
- Prometheus
- Grafana
- Silver Current freshness metrics
- row-count metrics
- freshness visualization and thresholds
- runtime evidence

---

## P3 — DLQ / Error Handling ✅

- CDC event validation
- Iceberg dead-letter table
- malformed-event isolation
- valid-event continuation
- runtime verification

---

# Technology Stack

| Component            | Version / Distribution | Role                         |
| -------------------- | ---------------------- | ---------------------------- |
| PostgreSQL           | 15                     | Operational source database  |
| Apache Spark         | 3.5.3                  | Batch + streaming processing |
| Apache Iceberg       | 1.6.0                  | Lakehouse table format       |
| MinIO                | Repository image       | S3-compatible object storage |
| Iceberg REST Catalog | 1.6.x                  | Shared Spark / Trino catalog |
| Apache Airflow       | 2.10.0                 | Workflow orchestration       |
| Debezium             | 2.6                    | Change Data Capture          |
| Confluent Platform   | 7.6                    | Kafka distribution           |
| Apache Kafka Broker  | 3.6.x                  | Event streaming              |
| Trino                | 443                    | Interactive SQL query engine |
| dbt Core             | Repository-pinned      | Gold models and tests        |
| OpenMetadata         | 1.5.6                  | Catalog, lineage, governance |
| Prometheus           | Repository-pinned      | Metrics collection           |
| Grafana              | Repository-pinned      | Metrics visualization        |
| Docker Compose       | —                      | Local platform deployment    |

> `Confluent Platform 7.6` is the distribution version and should not be described as `Apache Kafka 7.6`.

---

# Documentation

Start at [docs/INDEX.md](docs/INDEX.md) — it maps every document by reader
(assessor, new developer, on-call, analyst, auditor), so you do not have to
guess which of the ~40 files applies to you.

## Operations and incident response

| Document                                                       | Purpose                                                                  |
| -------------------------------------------------------------- | ------------------------------------------------------------------------ |
| [RUNBOOK.md](RUNBOOK.md)                                       | Operations manual — start/stop services, run the ETL, query, troubleshoot |
| [Incident Runbook](docs/04-operations/INCIDENT_RUNBOOK.md)     | Data-incident procedures: S1 source partition missing, S2 Gold produced no rows, S3 DQ failure into quarantine, S4 schema drift, S5 CDC lag, S6 serving snapshot mismatch, S7 wrong backfill date, S8 catalog name. Each ends with an RCA section and a verification step that proves the incident is actually cleared |
| [dbt project](dbt/README.md)                                     | Serving-layer deployment, semantic layer (`mf`)                          |

## Architecture and decisions

| Document                                                            | Purpose                                                     |
| ------------------------------------------------------------------- | ----------------------------------------------------------- |
| [Architecture](docs/02-architecture/architecture.md)                | Detailed technical architecture                             |
| [Architecture Decision Records](docs/02-architecture/adr/README.md) | 11 decisions with context, the choice made, and what it costs — why `overwritePartitions` rather than MERGE, why business dates are derived explicitly, why the serving layer is a table |
| [CDC Pipeline](docs/02-architecture/cdc-pipeline.md)                | Postgres → Debezium → Kafka → Spark Streaming → Iceberg      |
| [Observability Design](docs/02-architecture/observability-design.md) | Prometheus, Grafana, alerting                               |

## Data and quality

| Document                                                                    | Purpose                                                     |
| --------------------------------------------------------------------------- | ----------------------------------------------------------- |
| [Data Dictionary](docs/03-data/DATA_DICTIONARY.md)                          | Every table and column, generated from DDL and contracts     |
| [Data Input](docs/03-data/data-input-documentation.md)                      | Source tables and generation rules                           |
| [Data Output](docs/03-data/data-output-documentation.md)                    | Gold and serving tables for analysts                         |
| [Glossary](docs/03-data/GLOSSARY.md)                                        | Term definitions                                             |
| [Data Quality](docs/05-quality/DATA_QUALITY.md)                             | The 9 check types, and which invariants they do not cover    |
| [Evidence Manifest](docs/05-quality/EVIDENCE_MANIFEST.md)                   | How published numbers are generated and drift-checked        |
| [Testing Strategy](docs/05-quality/TESTING_STRATEGY.md)                     | The five verification layers                                 |
| [Technical Debt](docs/05-quality/technical-debt.md)                         | Known gaps, each with the condition that would close it      |

## Security and compliance

| Document                                                                   | Purpose                                              |
| -------------------------------------------------------------------------- | ---------------------------------------------------- |
| [SECURITY.md](SECURITY.md)                                                 | Vulnerability reporting, secrets handling, PII       |
| [PII Inventory](docs/06-security-compliance/PII_INVENTORY.md)              | The 31 tables holding personal data, and what does not protect them |
| [AI Governance](docs/06-security-compliance/AI_GOVERNANCE_FRAMEWORK.md)    | Model risk and governance                            |

## Demo and evidence

| Document                                                       | Purpose                             |
| -------------------------------------------------------------- | ----------------------------------- |
| [Demo guide](DEMO_GUIDE.md)                                    | Authoritative end-to-end demo       |
| [Evidence](docs/evidence)                                      | Runtime verification artifacts      |
| [P1 CDC Evidence](docs/evidence/p1-cdc-consolidation)          | CDC consolidation verification      |
| [P2 Observability Evidence](docs/evidence/p2-observability)    | Observability verification          |

## Project

| Document                        | Purpose                                       |
| ------------------------------- | --------------------------------------------- |
| [CONTRIBUTING.md](CONTRIBUTING.md) | Branch, commit, test and lint conventions  |
| [CHANGELOG.md](CHANGELOG.md)    | Release history                               |
| [Roadmap](docs/09-analysis/ROADMAP.md) | What is planned, and the measurement behind each item |
| [JD Market Analysis](docs/09-analysis/JD_MARKET_ANALYSIS.md) | 14 JD files, 2.77M characters, ~490 postings |

---

# Architecture Principles

### PostgreSQL remains the source of truth

```text
PostgreSQL
= operational source of truth

Silver SCD2
= derived historical representation

Silver Current
= derived latest-state representation
```

---

### Bronze CDC remains append-only

```text
Bronze CDC
= audit + replay boundary
```

---

### Historical and current-state semantics are separated

```text
Silver SCD2
= What was true then?

Silver Current
= What is true now?
```

---

### Spark owns Medallion transformations

```text
Spark
Bronze → Silver → Gold
```

dbt operates downstream on curated Gold analytical models.

---

### Watermarks advance after successful target processing

```text
Read
→ Deduplicate
→ MERGE
→ Success
→ Update Watermark
```

---

### Replay-safe processing over unsupported exactly-once claims

The platform uses:

- Spark checkpoints
- persisted watermarks
- deduplication
- idempotent Iceberg MERGE

It does not claim one globally coordinated exactly-once transaction across PostgreSQL, Debezium, Kafka, Spark, Bronze, Silver, and metadata state.

---

### Control planes stay separate from the data path

Airflow, OpenMetadata, governance, CI/CD, and observability coordinate or inspect the platform.

They do not replace the physical processing flow.

---

# Interview-Ready Summary

> I built a production-like banking data platform with separate scheduled batch and near-real-time CDC paths. The batch pipeline uses Spark, Iceberg, and MinIO to build SCD1/SCD2 dimensions, fact tables, and Gold analytical marts. In parallel, Debezium captures PostgreSQL WAL changes into Kafka, Spark Structured Streaming validates and persists append-only Bronze CDC events, and a config-driven consolidation engine derives customer, account and online transaction current-state tables using Iceberg snapshot watermarks, deduplication, and idempotent Iceberg MERGE. The platform also includes Airflow orchestration, Trino/dbt analytical publication, OpenMetadata governance, Data Quality, DLQ-based error isolation, CI/CD, and lightweight CDC freshness observability.

---

# Release

Portfolio release:

**[`portfolio-v1.0`](https://github.com/minzi03/banking_data_platform/releases/tag/portfolio-v1.0)**

Repository:

**https://github.com/minzi03/banking_data_platform**

---

# License

MIT
