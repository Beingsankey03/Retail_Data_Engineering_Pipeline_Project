# Business Case and Production Design
## Retail Data Engineering Pipeline (Project 1)

> **About this document:** The company, its problems and its numbers are **fictional**, created to give the project a realistic business context. The project is a personal learning build on synthetic data. It is not based on any employer or client work.

### How to read the status tags

| Tag | Meaning |
|---|---|
| ✅ **Built** | Implemented and demonstrated in the project on Databricks Free Edition |
| 📐 **Design** | Documented design with the Azure production equivalent; not buildable on the free tier |
| 🧪 **Optional** | Stretch goal if time permits |

Update the tags honestly as you build. The tags are what keep this portfolio credible in an interview.

---

## Table of Contents

1. [Company Context](#1-company-context)
2. [Problems the Business Faces](#2-problems-the-business-faces)
3. [Goals, Requirements and SLAs](#3-goals-requirements-and-slas)
4. [Solution Overview](#4-solution-overview)
5. [Environment and Naming Standards](#5-environment-and-naming-standards)
6. [Data Flow per Entity](#6-data-flow-per-entity)
7. [Pipeline Design by Layer](#7-pipeline-design-by-layer)
8. [Production Scenarios and How They Are Handled](#8-production-scenarios-and-how-they-are-handled)
9. [Data Governance](#9-data-governance)
10. [PII Protection and Data Masking](#10-pii-protection-and-data-masking)
11. [Security](#11-security)
12. [Performance Optimization](#12-performance-optimization)
13. [Reliability and Recovery](#13-reliability-and-recovery)
14. [Observability and Alerting](#14-observability-and-alerting)
15. [Testing and CI/CD](#15-testing-and-cicd)
16. [Cost Management](#16-cost-management)
17. [Production Readiness Checklist](#17-production-readiness-checklist)
18. [Build Phases](#18-build-phases)
19. [Interview Talking Points](#19-interview-talking-points)

---

## 1. Company Context

**BrightMart** (fictional) is a retail chain with about 120 physical stores across India and an online store. Each day it produces:

- Order and line-item data from store POS systems and the website
- Payment records from the payment gateway
- Customer registrations and profile updates
- Product catalog and price changes
- Store master data changes

Data arrives as files (CSV and JSON) dropped by different source systems into a shared location. Business teams (Sales, Marketing, Finance, Operations) need trustworthy daily numbers.

---

## 2. Problems the Business Faces

| # | Problem | Business impact | Root cause | How this project solves it |
|---|---|---|---|---|
| 1 | Sales reports from different teams disagree | Leadership loses trust in data; hours lost reconciling | No single source of truth; each team builds its own extracts | One governed Gold layer (star schema) as the only reporting source |
| 2 | Duplicate orders and payments | Revenue overstated | POS retries and files re-sent by sources | Deduplication on business keys in Silver; idempotent `MERGE` |
| 3 | Late-arriving records | Yesterday's numbers change after the report is sent | Stores that go offline sync next day | Merge on business key; late-data window reprocessing; reports based on order date, not arrival date |
| 4 | Customer address changes overwrite history | Cannot analyze sales by region *as of purchase date* | Simple overwrite updates | SCD Type 2 on customer dimension |
| 5 | Bad data breaks loads or vanishes silently | Missing revenue or failed jobs at 6 AM | No validation layer | Data quality rules with quarantine table and rejection reasons |
| 6 | Reruns create duplicates; full reload every day takes hours | Slow delivery; risky reruns | Manual, non-incremental loads | Auto Loader checkpoints (incremental) and idempotent writes |
| 7 | Source schema changes break the pipeline | Pipeline outage whenever a source adds a column | Rigid, hand-coded schemas | Schema evolution with rescued data column |
| 8 | PII exposed in analyst extracts | Compliance risk under India's DPDP Act 2023 | No separation of sensitive data | PII isolation, masking, access control, erasure process |
| 9 | Failures discovered by business users the next morning | Decisions made on stale or wrong data | No monitoring | Audit table, run metrics, failure alerts, freshness checks |
| 10 | Slow queries and growing storage cost | Dashboards time out; costs creep up | Small files, no maintenance, poor layout | `OPTIMIZE`, clustering, file sizing, `VACUUM`, aggregates |
| 11 | No lineage or ownership | Nobody knows where a number comes from or who fixes it | Undocumented pipelines | Unity Catalog lineage, table ownership, data dictionary |
| 12 | Changes pushed straight to production | Regressions reach reports | No environments or testing | Dev/prod separation, tests, Git-based promotion |

---

## 3. Goals, Requirements and SLAs

### Functional requirements

- Ingest orders, order items, payments, customers, products and stores incrementally
- Maintain customer history (SCD Type 2)
- Provide a star schema and daily store sales aggregate
- Isolate and report invalid records
- Support safe reruns and historical backfills

### Non-functional requirements (illustrative SLAs)

| Area | Target |
|---|---|
| Freshness | Gold tables updated daily by 07:00 IST |
| Reliability | 99% of scheduled runs succeed without manual action |
| Data quality | Alert if more than 2% of a batch is quarantined |
| Reconciliation | Row counts must balance across layers (see equation below) |
| Security | No raw PII visible in Gold or to analyst roles |
| Recoverability | Any table restorable to a previous version within the retention window |
| Cost | Zero spend in this project; design notes list production cost levers |

### Reconciliation equation (checked every run)

```
Bronze rows in batch = Silver rows written + Quarantined rows + Duplicates removed
```

If this does not balance, the run is marked failed and an alert is raised.

---

## 4. Solution Overview

Medallion architecture on Databricks with Delta Lake:

```
Source files → Bronze (raw, append-only) → Silver (clean, validated, history) → Gold (star schema, aggregates)
                                               └→ Quarantine (rejected records + reason)
Cross-cutting: Governance · Security · Observability · Orchestration · CI/CD
```

**Why medallion:** raw data is preserved for audit and replay (Bronze), business rules live in one place (Silver), and consumers get stable, simple models (Gold). A bug in Silver logic can be fixed and replayed from Bronze without going back to the sources.

---

## 5. Environment and Naming Standards

### Catalog and schema layout ✅ Built

```
retail (catalog)           -- use the default catalog if catalog creation is unavailable
├── landing                -- volumes holding raw source files
├── bronze                 -- raw ingested tables
├── silver                 -- cleaned and conformed tables
├── gold                   -- consumption models
├── quarantine             -- rejected records
├── restricted             -- PII-bearing tables (tight access)
└── ops                    -- audit, run metrics, DQ results, config
```

**Services and environments:** the full list of Databricks services, Azure production services, Unity Catalog objects and the dev / test / prod model is in [README section 3](../README.md#3-platforms-services-and-environments).

**Environments:** In production there would be separate `dev`, `test` and `prod` workspaces or catalogs. On Free Edition, simulate it with schema suffixes (`bronze_dev`, `bronze_test`, `bronze_prod`) driven by a single `ENV` parameter in the notebooks. 📐 Design for true workspace separation.

### Naming conventions

| Object | Convention | Example |
|---|---|---|
| Bronze table | `bronze.<source>_<entity>` | `bronze.pos_orders` |
| Silver table | `silver.<entity>` | `silver.orders` |
| Dimension | `gold.dim_<entity>` | `gold.dim_customer` |
| Fact | `gold.fact_<process>` | `gold.fact_sales` |
| Aggregate | `gold.agg_<grain>_<subject>` | `gold.agg_daily_store_sales` |
| Audit columns | prefixed with underscore | `_ingest_ts`, `_source_file`, `_batch_id` |

### Landing zone layout ✅ Built

```
/Volumes/retail/landing/raw/<entity>/ingest_date=YYYY-MM-DD/<file>
```

---

## 6. Data Flow per Entity

| Entity | Business key | Bronze | Silver transformations | Gold output |
|---|---|---|---|---|
| customers | `customer_id` | Raw CSV + metadata | Trim, standardize case, validate email and phone, SCD Type 2, split PII into restricted table | `dim_customer` (masked, history) |
| products | `product_id` | Raw CSV + metadata | Cast price, validate price > 0, standardize category and brand | `dim_product` |
| stores | `store_id` | Raw CSV + metadata | Standardize city and region, deduplicate | `dim_store` |
| orders | `order_id` | Raw JSON + metadata | Cast dates, validate status values, check customer and store exist, dedupe, merge | joins into `fact_sales` |
| order_items | `order_id` + `line_no` | Raw JSON + metadata | Validate quantity and price, compute line amount and discount, dedupe | `fact_sales` (grain: order line) |
| payments | `payment_id` | Raw CSV + metadata | Validate amount and method, link to order, dedupe | payment attributes on `fact_sales`; reconciliation checks |

### End-to-end flow of one order

1. POS exports a JSON file to the landing Volume.
2. Auto Loader detects the new file and appends rows to `bronze.pos_orders` with `_ingest_ts`, `_source_file`, `_batch_id`.
3. Silver reads only the new Bronze batch, casts types, validates, and removes duplicates.
4. Valid rows are merged into `silver.orders`; invalid rows go to `quarantine.orders_rejected` with a reason.
5. Gold resolves surrogate keys (customer as of the order date, product, store, date) and merges into `gold.fact_sales`.
6. `gold.agg_daily_store_sales` is refreshed for the affected dates only.
7. The audit table records counts at every step, and the reconciliation check runs.

---

## 7. Pipeline Design by Layer

### 7.1 Bronze ✅ Built

- **Pattern:** Auto Loader (`cloudFiles`) with a checkpoint per table; append-only
- **Principles:** store data exactly as received, never transform business values here
- **Added columns:** `_ingest_ts`, `_source_file`, `_batch_id`
- **Schema handling:** schema inference with a stored schema location; unknown fields captured in the rescued data column; schema changes raise an alert instead of failing silently
- **Bad files:** unreadable or malformed files are captured (corrupt record column) rather than stopping the stream
- **Why append-only:** enables audit, replay and debugging; Silver can always be rebuilt

### 7.2 Silver ✅ Built

- **Pattern:** read new Bronze data incrementally (by `_batch_id` or Change Data Feed), then validate, deduplicate, and `MERGE`
- **Deduplication:** `row_number()` over the business key ordered by latest `_ingest_ts` (and source update time where available)
- **Standardization:** trim whitespace, consistent casing, date and timestamp normalization (store in UTC, report in IST), consistent null handling
- **Validation:** rules in a central config (see data quality rules in the README); failing rows to quarantine with reason code
- **Idempotency:** `MERGE` on business key means rerunning a batch produces the same result
- **SCD Type 2 (customers):** on attribute change, close the old record (`effective_to`, `is_current = false`) and insert the new one in a single `MERGE`; handles multiple changes in one batch by ordering on source update time

### 7.3 Gold ✅ Built

- **Dimensions:** surrogate keys generated once and kept stable across reruns; an "Unknown" member row (key `-1`) for orphaned or missing references so facts never lose rows silently
- **`dim_date`:** generated calendar with fiscal period, weekend and holiday flags
- **`fact_sales`:** grain is one order line; customer key resolved *as of order date* using SCD Type 2 validity ranges
- **Aggregate:** `agg_daily_store_sales` recomputed only for impacted dates (partition overwrite or merge by date), not the full history
- **Contract:** Gold column names, types and meaning are documented and changes are versioned

### 7.4 Quarantine ✅ Built

Each rejected record keeps: source table, `rejection_reason`, `rule_id`, original payload, `_batch_id`, timestamp. A weekly review query ranks top rejection reasons so source teams can fix issues upstream. Quarantined records can be corrected and **reprocessed** through a replay notebook.

---

## 8. Production Scenarios and How They Are Handled

Capture a screenshot or query result as proof for each scenario you demonstrate.

| # | Scenario | What goes wrong | How the pipeline handles it | Status |
|---|---|---|---|---|
| 1 | Duplicate file delivered twice | Revenue doubles | Auto Loader skips already-processed files; Silver `MERGE` on business key | ✅ |
| 2 | Same order appears in two different files | Duplicate rows pass through | `row_number()` dedup, latest record wins, counts logged | ✅ |
| 3 | Late-arriving order (arrives 2 days late) | Past reports change unexpectedly | Merge by business key; aggregates recomputed for affected order dates; report uses order date | ✅ |
| 4 | Customer moves city | History lost on overwrite | SCD Type 2 closes old row, opens new row; facts keep the city at purchase time | ✅ |
| 5 | Multiple customer changes in one batch | Wrong "current" row | Order changes by source timestamp, apply sequentially in one `MERGE` | ✅ |
| 6 | New column appears in source | Pipeline fails | Rescued data column captures it; alert raised; schema updated through a reviewed change | ✅ |
| 7 | Column type changes (int to string) | Load failure or silent corruption | Bronze keeps raw; Silver cast failures go to quarantine; alert on cast failure rate | ✅ |
| 8 | Corrupt or truncated file | Stream stops | Corrupt records captured; file name logged; rest of batch continues | ✅ |
| 9 | Null or invalid keys, negative quantity | Wrong totals or failures | Validation rules and quarantine with reason | ✅ |
| 10 | Orphan records (order references unknown customer) | Fact rows lost or broken joins | Quarantine or map to "Unknown" member by policy; reported daily | ✅ |
| 11 | Job fails midway | Partial data | Delta transactions are atomic; checkpoints let it resume; retry then alert | ✅ |
| 12 | Rerun of a failed day | Duplicates | Idempotent `MERGE` and batch-scoped processing | ✅ |
| 13 | Historical backfill (reload 6 months) | Overload or inconsistencies | Parameterized date range; processed in chunks; SCD logic ordered by effective date | ✅ |
| 14 | Wrong transformation logic discovered after release | Bad data already in Gold | Fix logic, replay from Bronze; or restore Gold using Delta time travel (`RESTORE`) | ✅ |
| 15 | Accidental delete or bad update | Data loss | `DESCRIBE HISTORY` plus `RESTORE TABLE ... TO VERSION AS OF` | ✅ |
| 16 | Small file explosion | Slow reads | Auto compaction, optimized writes, scheduled `OPTIMIZE` | ✅ |
| 17 | Data skew (a few stores or products dominate) | Slow tasks, long stragglers | Adaptive Query Execution, broadcast small dimensions, salting if proven necessary | ✅/🧪 |
| 18 | Source stops sending data | Stale reports with no error | Freshness check: alert if no new file within expected window | ✅ |
| 19 | Sudden volume spike or drop | Hidden upstream issue | Row-count anomaly check against recent average | ✅ |
| 20 | Right-to-erasure request | Legal exposure | Delete from restricted PII table; tombstone in analytics; `VACUUM` after retention | ✅/📐 |
| 21 | Analyst needs customer analysis without PII | Privacy violation | Gold exposes masked or pseudonymous attributes only | ✅ |
| 22 | Credentials leaked in code | Security breach | Secrets in a secret scope or Key Vault; none in notebooks or Git | ✅/📐 |
| 23 | Two jobs write the same table | Conflicts | Delta optimistic concurrency; retry; schedule design avoids overlap | 📐 |
| 24 | Deployment breaks production | Outage | Dev/prod separation, tests, review before promotion | ✅/📐 |

---

## 9. Data Governance

### 9.1 Ownership and accountability

| Item | Practice |
|---|---|
| Data owner per domain | Documented in a data dictionary (Sales: orders, items, payments; Customer: customers; Merchandising: products; Operations: stores) |
| Data steward | Responsible for quality rules and fixing source issues |
| Table ownership | Set owner in Unity Catalog; document the owner in the table comment |
| Change management | Schema or rule changes go through a Git pull request with a description of impact |

### 9.2 Cataloging and documentation ✅ Built

- Table and column **comments** on every Silver and Gold object
- **Tags** for classification, for example `sensitivity = pii | internal | public`, `layer = gold`, `domain = sales`
- A **data dictionary** (`docs/data_dictionary.md`) generated from catalog metadata
- **Lineage:** Unity Catalog captures table and column lineage automatically; include a lineage screenshot

### 9.3 Data classification

| Class | Examples | Handling |
|---|---|---|
| Restricted (PII) | Name, email, phone, address, date of birth | Isolated in `restricted` schema; masked everywhere else |
| Confidential | Payment amounts, margins, discounts | Role-based access |
| Internal | Orders, products, stores | Standard analyst access |
| Public | Store locations, category names | Open |

### 9.4 Data contracts 📐 Design / ✅ Documented

Each source has an agreed contract: file format, schema, required fields, delivery time, and expected volume range. Breaches (late file, missing field) raise an alert to the owner instead of being silently absorbed.

### 9.5 Retention and lifecycle

| Layer | Retention (illustrative) | Reason |
|---|---|---|
| Landing files | 90 days, then archive | Replay and audit |
| Bronze | 13 months | Reprocessing window |
| Silver | Per business need | Trusted history |
| Gold | Per business need | Reporting |
| Quarantine | 6 months | Investigation |
| Delta log and time travel | 30 days, set explicitly | Recovery versus storage cost |

### 9.6 Quality governance

- Rules are defined once in config and applied consistently
- Every run stores pass and fail counts per rule in `ops.dq_results`
- A **quality scorecard** (pass rate by table and rule over time) is built as a simple query or dashboard
- Thresholds decide whether a run **warns** or **fails**

---

## 10. PII Protection and Data Masking

### 10.1 PII inventory

| Entity | Column | Class | Treatment in Gold / analyst view |
|---|---|---|---|
| customers | full_name | PII | Pseudonymized (hash) or removed |
| customers | email | PII | Masked (`a***@domain.com`) or hashed for joins |
| customers | phone | PII | Last 4 digits only |
| customers | address / street | PII | Removed; keep city, state, pincode prefix |
| customers | date_of_birth | PII | Replaced with age band |
| payments | card_last4 | Sensitive | Not exposed to analysts |
| payments | full card number | Prohibited | **Never ingested or stored** (PCI scope avoided by design) |

### 10.2 Approach: the "PII vault" pattern ✅ Built

1. In Silver, split customer data into two tables:
   - `restricted.customer_pii` (name, email, phone, address, DOB) keyed by `customer_key`
   - `silver.customers` (non-sensitive attributes plus `customer_key`)
2. Only a small privileged role can read `restricted`.
3. Gold `dim_customer` carries masked or derived attributes only (age band, city, segment, hashed email for deduplication or marketing joins).

This works on Free Edition without any special masking feature and is easy to explain in interviews.

### 10.3 Masking techniques used

| Technique | Use | Example |
|---|---|---|
| Hashing with salt (SHA-256) | Pseudonymous join key | `sha2(concat(email, salt), 256)` |
| Partial masking | Display values | `regexp_replace(phone, '\\d(?=\\d{4})', 'X')` |
| Generalization | Reduce identifiability | DOB to age band; address to city |
| Suppression | Remove completely | Drop street address in Gold |
| Tokenization 📐 | Reversible by authorized service | Token vault in production |

The salt is stored as a secret, never in code.

### 10.4 Dynamic masking ✅/📐

Use Unity Catalog **column masks and row filters** or **dynamic views** (`is_account_group_member()`) so that privileged groups see real values and everyone else sees masked values. *Check feature availability in your workspace before relying on it; if a feature is unavailable on the free tier, keep the vault pattern as the implemented control and document dynamic masking as the production design.*

### 10.5 Access model for sensitive data

| Role (group) | Bronze | Silver | Restricted PII | Gold |
|---|---|---|---|---|
| `data_engineers` | Read/write | Read/write | Read (break-glass, logged) | Read/write |
| `data_analysts` | None | None | None | Read (masked) |
| `bi_service_principal` | None | None | None | Read |
| `privacy_officer` | None | None | Read | None |

> On a single-user free account the groups cannot be tested with real separate users. Keep the `GRANT` statements as scripts in `security/` and say so honestly: "implemented as code, validated for syntax and single-user behaviour". 📐

### 10.6 Right to erasure (DPDP / GDPR-style) ✅ Built as procedure

1. Locate the customer by `customer_key` in `restricted.customer_pii`.
2. `DELETE` the PII row; replace analytics attributes with anonymized values.
3. Keep non-identifying facts (order totals) for financial records.
4. Run `VACUUM` after the retention window so old file versions containing PII are physically removed.
5. Log the request and completion in `ops.privacy_requests`.

Note that **Delta time travel retains old data** until `VACUUM`, so erasure is not complete until the retention period passes. Mention this in interviews; it shows real understanding.

---

## 11. Security

| Control | Production design (Azure) | In this project |
|---|---|---|
| **Authentication** | Microsoft Entra ID SSO, MFA, SCIM-provisioned users and groups | 📐 Design; single login on Free Edition |
| **Authorization** | Unity Catalog grants to groups, least privilege, no direct user grants | ✅ `GRANT` scripts for catalog, schema and table level |
| **Service identities** | Service principals for jobs and BI tools, no personal tokens in jobs | 📐 Design |
| **Secrets** | Azure Key Vault-backed secret scopes | ✅ Databricks secrets where available; otherwise no secrets in code; 📐 Key Vault |
| **Encryption at rest** | Storage-level encryption, optional customer-managed keys | 📐 Design |
| **Encryption in transit** | TLS everywhere | ✅ Platform default |
| **Network** | VNet injection, private endpoints, no public storage access, firewall rules | 📐 Design |
| **Storage access** | Managed identity and external locations with storage credentials in Unity Catalog | 📐 Design |
| **Auditability** | Unity Catalog audit logs and system tables; log table access to PII | ✅ Query system tables if exposed; 📐 Log Analytics integration |
| **Code security** | Private repo, branch protection, secret scanning, `.gitignore` for credentials | ✅ Built |
| **Data exfiltration controls** | Restrict export and download for sensitive tables | 📐 Design |
| **Least privilege review** | Periodic access review | 📐 Process |

### Security rules for the repository ✅

- Never commit tokens, keys, connection strings or real data
- `.gitignore` covers `.env`, `*.pem`, `secrets*`, local data folders
- Use only synthetic data
- Review notebook output before committing (clear outputs that may show sensitive values)

---

## 12. Performance Optimization

Each technique below should be demonstrated with a **before and after** measurement (query time, files scanned, data scanned). Record it in the table at the end.

### 12.1 Storage and layout

| Technique | Purpose | Notes |
|---|---|---|
| Optimized writes and auto compaction | Avoid small files at write time | Enable table properties |
| Scheduled `OPTIMIZE` | Compact files toward a healthy size | Run after large loads, not after every tiny batch |
| **Liquid clustering** (or Z-ORDER) | Speed up filters on common columns | Cluster `fact_sales` by `date_key`, `store_key` |
| Partitioning (use sparingly) | Prune by date for very large tables | Avoid over-partitioning; small tables should not be partitioned |
| `VACUUM` with explicit retention | Reclaim storage | Keep enough history for recovery |
| Data skipping and column statistics | Fewer files read | Keep stats on filter columns |
| Column pruning and Parquet/Delta | Read only needed columns | Select explicit columns, never `SELECT *` in pipelines |

### 12.2 Processing

| Technique | Purpose |
|---|---|
| **Incremental processing** | Process only new data (Auto Loader, batch-scoped reads, Change Data Feed) |
| Broadcast joins for small dimensions | Avoid shuffles |
| Adaptive Query Execution | Dynamic partition coalescing, skew join handling |
| Filter early, project early | Reduce data before joins |
| Avoid Python UDFs | Use built-in Spark functions for speed |
| Avoid `collect()` and `toPandas()` on large data | Protect driver memory |
| Shuffle partition tuning | Right-size for data volume |
| Caching only when reused | Avoid memory waste |
| Merge optimization | Include partition or cluster columns in merge condition to prune files |
| Pre-aggregation | `agg_daily_store_sales` serves dashboards without scanning facts |

### 12.3 Measurement template (fill with real numbers)

| Optimization | Metric | Before | After | Improvement |
|---|---|---|---|---|
| Compact small files | Files in `fact_sales` | `___` | `___` | `___` |
| Liquid clustering | Query time for one-store, one-month filter | `___` | `___` | `___` |
| Broadcast join | Join stage duration | `___` | `___` | `___` |
| Aggregate table | Dashboard query time | `___` | `___` | `___` |
| Incremental vs full reload | Pipeline runtime | `___` | `___` | `___` |

---

## 13. Reliability and Recovery

| Capability | Design |
|---|---|
| **Atomicity** | Delta ACID transactions; a failed write leaves no partial data |
| **Idempotency** | Every write is a `MERGE` or a batch-scoped overwrite; reruns are safe |
| **Checkpointing** | Auto Loader checkpoints guarantee exactly-once file processing |
| **Retries** | Task-level retries with backoff in Workflows for transient errors |
| **Failure isolation** | Tasks are independent per entity; one entity failing does not corrupt others |
| **Dependency control** | Gold tasks run only if upstream Silver succeeded |
| **Recovery** | `RESTORE` to a previous Delta version; replay from Bronze |
| **Backfill** | Parameterized `start_date` and `end_date` job parameters |
| **Quarantine replay** | Fix and reprocess rejected records |
| **Disaster recovery** 📐 | Geo-redundant storage, repository and job definitions in Git, infrastructure as code, documented recovery runbook |

### Runbook (write `docs/runbook.md`)

For each failure type document: symptom, likely cause, check, fix, and escalation. Examples: *Bronze task failed*, *quarantine rate above threshold*, *reconciliation mismatch*, *source file missing*, *schema change alert*.

---

## 14. Observability and Alerting

### 14.1 Operational tables ✅ Built

| Table | Content |
|---|---|
| `ops.pipeline_runs` | run id, job, start, end, status, duration, triggered by |
| `ops.table_audit` | per run and table: rows read, written, updated, rejected, duplicates removed |
| `ops.dq_results` | per run and rule: checked, failed, failure percentage, severity |
| `ops.freshness` | latest data timestamp per table versus expected |
| `ops.privacy_requests` | erasure request log |

### 14.2 Checks run every execution

- Reconciliation equation across layers
- Freshness (latest `order_date` and latest file arrival)
- Volume anomaly versus trailing average
- Quarantine rate versus threshold
- Duplicate rate versus threshold
- Referential checks between Gold facts and dimensions (no unexpected orphans)

### 14.3 Alerting

| Condition | Severity | Action |
|---|---|---|
| Task failure after retries | High | Job failure notification |
| Reconciliation mismatch | High | Fail the run |
| Quarantine rate above threshold | Medium | Warn and notify |
| Source file missing or late | Medium | Notify source owner |
| Schema change detected | Medium | Notify engineering |
| Runtime far above normal | Low | Investigate |

Free Edition supports job notifications; 📐 production would add Azure Monitor, Log Analytics, Teams or PagerDuty integration.

### 14.4 Pipeline health dashboard 🧪

A simple dashboard over `ops` tables showing success rate, runtime trend, rows processed, quarantine trend and freshness.

---

## 15. Testing and CI/CD

### 15.1 Test types

| Level | What | Tool |
|---|---|---|
| Unit tests | DQ functions, masking functions, SCD logic on small DataFrames | `pytest` |
| Data tests | Uniqueness of keys, not-null, accepted values, referential integrity on Gold | SQL assertions or notebook checks |
| Integration test | End-to-end run on a small dataset with known expected output | Test notebook or job |
| Regression test | Re-run with the same input and confirm identical output (idempotency) | Compare counts and checksums |
| Reconciliation test | Source totals versus Gold totals | SQL |

### 15.2 Source control and promotion

- Trunk-based or simple feature-branch workflow with pull requests
- Notebooks stored as source files; shared logic in `utils/`
- 📐 **CI/CD:** GitHub Actions runs linting and unit tests on every pull request; Databricks Asset Bundles deploy jobs to dev, then prod, with approval
- ✅ At minimum: Git folders in Databricks, tests in repo, `ENV` parameter, exported job definition

### 15.3 Quality gates before promotion

- Unit tests pass
- Integration test passes with reconciliation balanced
- No secrets detected
- Table and column comments present for new Gold objects

---

## 16. Cost Management

### In this project ✅ (zero spend)

- Use Databricks Free Edition only; do not attach a paid Azure subscription or cloud account
- Keep the generated dataset small (thousands to a few hundred thousand rows)
- Avoid features that require paid compute; if a step might incur cost, check before running it
- Remember free tier quotas and limits; schedule only what you need

### Production cost levers 📐 (to discuss in interviews)

| Lever | Practice |
|---|---|
| Right-size compute | Job clusters or serverless sized to workload |
| Auto-termination | Shut down idle compute |
| Job clusters over all-purpose | Cheaper for scheduled work |
| Spot instances | For fault-tolerant batch workloads |
| Incremental processing | Avoid full reloads |
| Storage lifecycle | Archive or delete old files; tune `VACUUM` retention |
| Pre-aggregation | Reduce repeated heavy queries |
| Tagging and budgets | Cost attribution per project and alerts on overspend |
| Monitoring | Track cost per pipeline run |

---

## 17. Production Readiness Checklist

| Area | Item | Status |
|---|---|---|
| Ingestion | Incremental with checkpoints | ☐ |
| Ingestion | Schema evolution and rescued data | ☐ |
| Quality | Rules in config, quarantine with reasons | ☐ |
| Quality | Reconciliation across layers | ☐ |
| Modeling | Star schema with surrogate keys and Unknown member | ☐ |
| Modeling | SCD Type 2 with point-in-time join | ☐ |
| Reliability | Idempotent writes and safe reruns | ☐ |
| Reliability | Retries, dependencies, backfill parameters | ☐ |
| Recovery | `RESTORE` demonstrated | ☐ |
| Governance | Table and column comments, tags, ownership | ☐ |
| Governance | Data dictionary and lineage screenshot | ☐ |
| Privacy | PII vault split and masked Gold | ☐ |
| Privacy | Erasure procedure documented and tested | ☐ |
| Security | Grants scripted, no secrets in Git | ☐ |
| Performance | Before and after measurements recorded | ☐ |
| Observability | Audit tables, freshness and anomaly checks | ☐ |
| Observability | Failure notifications configured | ☐ |
| Testing | Unit and integration tests in repo | ☐ |
| Docs | README, architecture, runbook, design decisions | ☐ |
| Cost | Confirmed zero-cost setup | ☐ |

---

## 18. Build Phases

| Phase | Focus | Deliverables |
|---|---|---|
| 1 | Foundations | Catalog and schemas, naming standards, data generator, data dictionary draft |
| 2 | Bronze | Auto Loader for all entities, metadata columns, schema evolution test |
| 3 | Silver core | Cleaning, dedup, validation, quarantine, audit tables |
| 4 | Silver advanced | SCD Type 2, PII vault split, late data handling |
| 5 | Gold | Dimensions, `fact_sales`, aggregate, Unknown members |
| 6 | Orchestration | Workflow with dependencies, retries, parameters, notifications |
| 7 | Performance | `OPTIMIZE`, clustering, broadcast joins, measurements |
| 8 | Governance and security | Comments, tags, grants, masking, erasure procedure, lineage |
| 9 | Testing and docs | `pytest`, integration test, runbook, README results and screenshots |
| 10 | Polish | Resume bullets, LinkedIn post, 2-minute walkthrough script |

---

## 19. Interview Talking Points

Be ready to answer these from your own build experience:

1. **Why medallion?** Replayability, separation of concerns, auditability.
2. **How do you guarantee no duplicates on rerun?** Checkpoints plus idempotent `MERGE` on business keys.
3. **How did you implement SCD Type 2 and join facts to the right version?** Validity ranges and a point-in-time join on order date.
4. **What happens with bad records?** Quarantine with reason codes, thresholds, replay after fix.
5. **How do you handle late data?** Merge by business key; recompute affected aggregates; report by event date.
6. **How do you protect PII?** Vault pattern, masking, grants, erasure with `VACUUM`.
7. **How did you optimize?** Small files, clustering, broadcast joins, incremental loads, with measured results.
8. **How would you run this on Azure in production?** ADF for orchestration of ingestion, ADLS Gen2 storage, Unity Catalog external locations, Key Vault secrets, Entra ID groups, private networking, Azure Monitor, CI/CD with Asset Bundles.
9. **What failed and how did you fix it?** Use real stories from the "Challenges and Learnings" section.
10. **What would you do differently at 100x scale?** Streaming or micro-batch, stricter partitioning and clustering strategy, data contracts enforced at ingestion, Delta Live Tables or declarative pipelines, cost controls.

### Honesty rule for interviews

Say clearly which parts you **built** and which are **designed**. For example: "I built the PII vault, masking and grants as code on Databricks Free Edition. For network isolation and Key Vault I documented the Azure design and can walk you through it." That answer is stronger than overclaiming.
