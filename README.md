# Retail Data Engineering Pipeline (Medallion Architecture on Databricks)

An end-to-end batch data pipeline that ingests raw retail data, cleans and validates it, and publishes an analytics-ready star schema using **Databricks, PySpark, Delta Lake and SQL**, built entirely on free tooling.

> **Note:** This is a personal learning project built on synthetic data. It is not based on any employer or client work.

📄 **Full business case, production scenarios, governance, security and masking design:** [docs/BUSINESS_CASE_AND_PRODUCTION_DESIGN.md](docs/BUSINESS_CASE_AND_PRODUCTION_DESIGN.md)

**Status tags used in this project:** ✅ Built on Databricks Free Edition · 📐 Design only (Azure production equivalent documented) · 🧪 Optional stretch goal

---

## Table of Contents

1. [Business Problem](#1-business-problem)
2. [Architecture](#2-architecture)
3. [Platforms, Services and Environments](#3-platforms-services-and-environments)
4. [Dataset](#4-dataset)
5. [Project Structure](#5-project-structure)
6. [Pipeline Workflow](#6-pipeline-workflow)
7. [Data Model (Gold Layer)](#7-data-model-gold-layer)
8. [Data Quality Rules](#8-data-quality-rules)
9. [Key Engineering Features](#9-key-engineering-features)
10. [Governance, Privacy and Security](#10-governance-privacy-and-security)
11. [Performance Optimization](#11-performance-optimization)
12. [Orchestration](#12-orchestration)
13. [Observability and Reliability](#13-observability-and-reliability)
14. [Testing and CI/CD](#14-testing-and-cicd)
15. [How to Run](#15-how-to-run)
16. [Sample Queries](#16-sample-queries)
17. [Results and Screenshots](#17-results-and-screenshots)
18. [Challenges and Learnings](#18-challenges-and-learnings)
19. [Implementation Status](#19-implementation-status)
20. [Future Improvements](#20-future-improvements)
21. [Author](#21-author)

---

## 1. Business Problem

A retail business collects orders, customers, products, stores and payments from multiple source systems as flat files. The data is messy: duplicates, nulls, inconsistent formats, late-arriving records and customers whose details change over time.

**Goal:** build a reliable, repeatable pipeline that

- ingests new files incrementally without reprocessing old ones,
- cleans and validates the data, isolating bad records instead of dropping them silently,
- preserves customer history when attributes change,
- delivers a star schema so analysts can answer questions like *daily sales by store*, *top products by revenue* and *repeat customer rate*,
- protects customer PII, enforces access control, and is observable, testable and recoverable like a production system.

The fictional retailer, its 12 business problems, SLAs and 24 production scenarios are detailed in the [business case document](docs/BUSINESS_CASE_AND_PRODUCTION_DESIGN.md).

---

## 2. Architecture

```mermaid
flowchart LR
    A[Source Files<br/>CSV / JSON<br/>Unity Catalog Volume] --> B[Bronze<br/>Raw Delta tables<br/>Auto Loader]
    B --> C[Silver<br/>Cleaned, deduplicated<br/>validated Delta tables]
    C --> D[Gold<br/>Star schema<br/>facts, dimensions, aggregates]
    C --> Q[Quarantine<br/>Rejected records<br/>with reason]
    D --> E[Consumption<br/>SQL queries<br/>BI dashboards]
    F[Databricks Workflows<br/>Orchestration] -.-> B
    F -.-> C
    F -.-> D
```

### Cross-cutting concerns

```mermaid
flowchart TB
    subgraph Pipeline
        S[Source] --> B[Bronze] --> SV[Silver] --> G[Gold]
    end
    GOV[Governance<br/>catalog, tags, lineage, ownership] -.-> Pipeline
    SEC[Security and Privacy<br/>grants, PII vault, masking, secrets] -.-> Pipeline
    OBS[Observability<br/>audit tables, DQ results, alerts] -.-> Pipeline
    CICD[Testing and CI/CD<br/>pytest, Git, environments] -.-> Pipeline
    PERF[Performance and Cost<br/>OPTIMIZE, clustering, incremental] -.-> Pipeline
```

### Layer responsibilities

| Layer | Purpose | Key operations |
|---|---|---|
| **Source** | Landing zone for raw files | Files arrive in dated folders |
| **Bronze** | Raw, append-only copy of source data | Auto Loader, schema capture, metadata columns |
| **Silver** | Trusted, cleaned data | Type casting, deduplication, null handling, validation, SCD Type 2, quarantine |
| **Gold** | Business-ready models | Star schema, aggregates, optimization |

### Role of Azure Data Factory (conceptual)

In an Azure production setup (see section 3.2), ADF would copy data from source systems to ADLS Gen2 and trigger the Databricks jobs. In this free-tier project, that role is played by files placed in a Unity Catalog Volume and by Databricks Workflows. The design maps directly: ADF copy activity → landing zone, ADF trigger/pipeline → Workflow schedule.

---

## 3. Platforms, Services and Environments

> **Zero-cost rule:** everything tagged ✅ runs on Databricks Free Edition. Azure services tagged 📐 are **not provisioned**; they are documented as the production design and mapped one-to-one to what is built here. Availability of individual Databricks features can differ by workspace, so verify each one in your own workspace before relying on it.

### 3.1 Databricks services used

| Service / feature | What it does in this project | Status |
|---|---|---|
| Databricks workspace (Free Edition) | Single workspace for all development and runs | ✅ |
| Serverless compute | Runs notebooks and jobs; no cluster management | ✅ |
| Notebooks and Git folders | Source-controlled notebooks synced with GitHub | ✅ |
| Delta Lake | ACID tables, `MERGE`, time travel, `RESTORE`, Change Data Feed | ✅ |
| Auto Loader (`cloudFiles`) | Incremental file ingestion into Bronze | ✅ |
| Unity Catalog | Catalog, schemas, tables, volumes, grants, tags, lineage | ✅ |
| Unity Catalog Volumes | Landing zone for raw files (stands in for ADLS Gen2) | ✅ |
| Databricks Workflows / Jobs | Orchestration, task dependencies, retries, parameters, notifications | ✅ |
| SQL editor and SQL warehouse | Analytics queries, validation queries, benchmarks | ✅ |
| Catalog Explorer and lineage view | Table metadata, lineage screenshots | ✅ |
| Databricks secrets | Salt for hashing and any credentials | ✅ if available, else no secrets used |
| System tables (audit, lineage, usage) | Access auditing and run history | ✅ if exposed, else 📐 |
| Dashboards | Pipeline health and sales dashboards | 🧪 |
| Databricks Asset Bundles | Environment deployment and promotion | 📐 |
| Delta Live Tables / Lakeflow pipelines | Declarative version of the same flow | 🧪 |

### 3.2 Azure services (production design)

| Azure service | Role in the production architecture | Maps to (this project) | Status |
|---|---|---|---|
| **Azure Databricks** (Premium tier) | Production compute platform with Unity Catalog, SSO and private networking | Databricks Free Edition | 📐 |
| **ADLS Gen2** | Data lake storage for landing, Bronze, Silver and Gold, with separate containers per layer and environment | Unity Catalog Volumes and managed tables | 📐 |
| **Azure Data Factory** | Copies files from source systems into the landing container, schedules and triggers Databricks jobs | Manually generated files and Workflow schedule | 📐 |
| **Azure Key Vault** | Stores secrets, keys and salts, surfaced through Key Vault-backed secret scopes | Databricks secrets | 📐 |
| **Microsoft Entra ID** | SSO, MFA, users and groups, service principals, SCIM provisioning to Databricks | Single login; role design in `security/` | 📐 |
| **Managed identity / Access Connector** | Lets Unity Catalog reach storage without keys | Not needed on Free Edition | 📐 |
| **Azure Virtual Network and Private Link** | Private connectivity, no public exposure of storage or workspace | Not available on free tier | 📐 |
| **Azure Monitor and Log Analytics** | Central logs, metrics and alert rules for jobs and platform | Job notifications and `ops` tables | 📐 |
| **Microsoft Purview** | Enterprise catalog, classification and cross-system lineage | Unity Catalog tags, comments and lineage | 📐 |
| **Azure DevOps or GitHub Actions** | CI/CD pipelines for tests and deployments | GitHub repo with optional Actions | 📐/🧪 |
| **Azure Policy and Cost Management** | Governance rules, budgets and cost alerts | Free-tier limits and zero-spend rule | 📐 |
| **Power BI** | Consumption layer over Gold (covered in Projects 3 and 4) | SQL queries on Gold | 📐 |

### 3.3 Unity Catalog objects

| Object | Used for | Status |
|---|---|---|
| Metastore | Top-level governance container (managed by the platform) | ✅ |
| Catalog `retail` | Project namespace; if creating a catalog is not possible, use the default catalog | ✅ |
| Schemas | `bronze`, `silver`, `gold`, `quarantine`, `restricted`, `ops`, `landing` | ✅ |
| Managed tables | All Delta tables in the layers above | ✅ |
| Volumes | Raw landing files and Auto Loader checkpoint and schema locations | ✅ |
| Groups and grants | `data_engineers`, `data_analysts`, `bi_service_principal`, `privacy_officer` (scripted in `security/grants.sql`) | ✅ as code |
| Tags and comments | Classification (`sensitivity`, `layer`, `domain`) and documentation | ✅ |
| Column masks / row filters or dynamic views | Role-based masking | ✅ if available, else vault pattern only |
| Lineage | Automatic table and column lineage | ✅ |
| External locations and storage credentials | Secure access to ADLS Gen2 | 📐 |

### 3.4 Environments

| Environment | Purpose | In this project (Free Edition) | In production design |
|---|---|---|---|
| **Local / Git** | Write and review code, run unit tests | VS Code or browser, GitHub repo, `pytest` | Same, plus pre-commit checks |
| **Dev** | Build and experiment with synthetic or sampled data | Schemas with `_dev` suffix, small generated data ✅ | Dev workspace, `retail_dev` catalog, dev storage account |
| **Test / Staging** | Integration test with a known dataset, reconciliation, performance checks | Schemas with `_test` suffix, fixed test dataset ✅ | Test workspace and catalog, production-like volumes |
| **Prod** | Scheduled, monitored, access-controlled runs | Schemas with `_prod` suffix, scheduled Workflow ✅ | Prod workspace, `retail_prod` catalog, separate storage, service principals only, change approval |

**How environments work here:** a single `ENV` job parameter (`dev`, `test` or `prod`) is read from `config/pipeline_config.yaml` and decides schema suffixes, volume paths and thresholds. No notebook hard-codes a table name.

**Promotion flow:**

```mermaid
flowchart LR
    L[Local / Git<br/>code + unit tests] --> PR[Pull request<br/>review + CI]
    PR --> D[Dev<br/>build and debug]
    D --> T[Test<br/>integration + reconciliation]
    T -->|approval| P[Prod<br/>scheduled and monitored]
```

**Production differences to mention in interviews:** separate workspaces and storage per environment, no human write access in prod (jobs run as service principals), deployments only through CI/CD, and prod data is never copied into dev unmasked.

### 3.5 Languages, libraries and tooling

| Area | Tools |
|---|---|
| Processing | PySpark, Spark SQL |
| Language | Python 3 |
| Data generation | Faker |
| Configuration | YAML (rules, thresholds, PII classification, environments) |
| Testing | `pytest` |
| CI | GitHub Actions 🧪 |
| Version control | Git and GitHub (private repo while developing) |
| Diagrams | Mermaid, draw.io |
| Documentation | Markdown |

---

## 4. Dataset

Synthetic retail data generated with Python and Faker (script in `data_generation/`).

| Entity | Description | Format |
|---|---|---|
| `customers` | Customer profile (name, email, city, segment) | CSV |
| `products` | Product catalog (category, brand, price) | CSV |
| `stores` | Store master (city, region, type) | CSV |
| `orders` | Order headers (customer, store, date, status) | JSON |
| `order_items` | Line items (product, quantity, unit price, discount) | JSON |
| `payments` | Payment records (method, amount, status) | CSV |

Data is generated in daily batches, including deliberately injected problems (duplicates, nulls, invalid values, late records, changed customer addresses) to exercise the pipeline.

Customer data includes synthetic PII (name, email, phone, address, date of birth) so that masking, access control and erasure can be demonstrated. No real personal data and no full card numbers are ever used.

> Fill in: row counts per entity and number of daily batches generated.

---

## 5. Project Structure

```
retail-data-engineering-pipeline/
│
├── README.md
├── .gitignore                        # excludes secrets, local data, outputs
├── requirements.txt
│
├── config/
│   ├── pipeline_config.yaml          # paths, ENV, thresholds, retention
│   ├── dq_rules.yaml                 # data quality rules (single source of truth)
│   └── pii_classification.yaml       # column-level sensitivity inventory
│
├── data_generation/
│   ├── generate_retail_data.py       # Faker-based generator
│   ├── inject_data_issues.py         # duplicates, nulls, late data, schema drift, address changes
│   └── config.yaml
│
├── notebooks/
│   ├── 00_setup/
│   │   ├── 00_create_catalog_schemas_volumes.py
│   │   └── 01_create_ops_tables.py
│   ├── 01_bronze/
│   │   ├── 01_bronze_customers.py
│   │   ├── 02_bronze_products.py
│   │   ├── 03_bronze_stores.py
│   │   ├── 04_bronze_orders.py
│   │   ├── 05_bronze_order_items.py
│   │   └── 06_bronze_payments.py
│   ├── 02_silver/
│   │   ├── 01_silver_customers_scd2_pii_split.py
│   │   ├── 02_silver_products.py
│   │   ├── 03_silver_stores.py
│   │   ├── 04_silver_orders.py
│   │   ├── 05_silver_order_items.py
│   │   └── 06_silver_payments.py
│   ├── 03_gold/
│   │   ├── 01_dim_customer.py
│   │   ├── 02_dim_product.py
│   │   ├── 03_dim_store.py
│   │   ├── 04_dim_date.py
│   │   ├── 05_fact_sales.py
│   │   └── 06_agg_daily_store_sales.py
│   ├── 04_maintenance/
│   │   ├── optimize_and_vacuum.py
│   │   └── restore_demo.py            # time travel / RESTORE demonstration
│   ├── 05_operations/
│   │   ├── reconciliation_checks.py
│   │   ├── freshness_and_anomaly_checks.py
│   │   ├── quarantine_replay.py
│   │   ├── backfill.py
│   │   └── erasure_request.py         # right-to-erasure procedure
│   └── 06_demo_scenarios/             # one notebook per production scenario
│
├── utils/
│   ├── dq_checks.py                  # reusable data quality functions
│   ├── masking.py                    # hashing, partial masking, generalization
│   ├── scd2.py                       # reusable SCD Type 2 merge logic
│   ├── audit_logging.py              # run, table and DQ logging
│   └── common.py                     # paths, config, helpers
│
├── security/
│   ├── grants.sql                    # catalog, schema, table privileges per role
│   ├── masking_views_or_policies.sql # dynamic views / column masks
│   └── access_matrix.md              # role-to-layer access model
│
├── governance/
│   ├── table_comments_and_tags.sql
│   ├── data_dictionary.md
│   ├── data_contracts.md             # per-source expectations (format, schema, timing)
│   └── retention_policy.md
│
├── sql/
│   ├── analytics_queries.sql
│   ├── validation_queries.sql
│   ├── ops_dashboard_queries.sql     # pipeline health, DQ scorecard
│   └── performance_benchmarks.sql
│
├── workflows/
│   └── retail_pipeline_job.json      # exported Workflow definition
│
├── ci/
│   └── github_actions_tests.yml      # lint and unit tests on pull request
│
├── docs/
│   ├── BUSINESS_CASE_AND_PRODUCTION_DESIGN.md
│   ├── architecture.md
│   ├── data_model_erd.png
│   ├── design_decisions.md
│   ├── runbook.md                    # failure types, checks and fixes
│   ├── performance_results.md        # before / after measurements
│   └── screenshots/
│
└── tests/
    ├── test_dq_checks.py
    ├── test_masking.py
    ├── test_scd2.py
    └── test_integration_expected_output.py
```

---

## 6. Pipeline Workflow

### Step 1: Setup
Create the catalog, the `bronze`, `silver`, `gold` and `ops` schemas, and a Volume for landing files.

### Step 2: Data generation
Run the generator to produce a daily batch of files in the landing Volume.

### Step 3: Bronze ingestion
- Auto Loader reads only new files using a checkpoint.
- Data is stored as-is in Delta, with added columns: `_ingest_ts`, `_source_file`, `_batch_id`.
- Schema evolution is handled with rescued data columns so unexpected fields do not break the load.

### Step 4: Silver transformation
- Cast data types, trim and standardize text, normalize dates.
- Remove duplicates using business keys and `row_number()` over a window.
- Apply data quality rules; failing rows go to a quarantine table with a rejection reason.
- Upsert using Delta `MERGE` so reruns are idempotent.
- Build `silver.customers` as **SCD Type 2** (`effective_from`, `effective_to`, `is_current`).

### Step 5: Gold modeling
- Build dimensions with surrogate keys and `dim_date`.
- Build `fact_sales` at order-line grain by joining silver orders, items, payments and dimension keys.
- Build the aggregate `agg_daily_store_sales` for fast reporting.

### Step 6: Maintenance and audit
- `OPTIMIZE` (with Z-ORDER on common filter columns) and `VACUUM` on large tables.
- Write a row to the audit table for every run: layer, table, rows read, rows written, rows rejected, status, duration.

---

## 7. Data Model (Gold Layer)

```mermaid
erDiagram
    FACT_SALES }o--|| DIM_CUSTOMER : customer_key
    FACT_SALES }o--|| DIM_PRODUCT : product_key
    FACT_SALES }o--|| DIM_STORE : store_key
    FACT_SALES }o--|| DIM_DATE : date_key

    FACT_SALES {
        bigint sales_key
        string order_id
        int order_line_no
        int customer_key
        int product_key
        int store_key
        int date_key
        int quantity
        decimal unit_price
        decimal discount_amount
        decimal net_amount
        string payment_method
        string order_status
    }
    DIM_CUSTOMER {
        int customer_key
        string customer_id
        string name
        string city
        string segment
        date effective_from
        date effective_to
        boolean is_current
    }
    DIM_PRODUCT {
        int product_key
        string product_id
        string product_name
        string category
        string brand
    }
    DIM_STORE {
        int store_key
        string store_id
        string store_name
        string city
        string region
    }
    DIM_DATE {
        int date_key
        date full_date
        int year
        int quarter
        int month
        int day_of_week
        boolean is_weekend
    }
```

**Grain of `fact_sales`:** one row per order line item.

> Adjust column names to match what you actually implement.

---

## 8. Data Quality Rules

| Entity | Rule | Action on failure |
|---|---|---|
| All | Primary/business key is not null | Quarantine |
| All | Duplicate business keys | Keep latest record, log count |
| customers | Valid email format | Quarantine |
| products | `price > 0` | Quarantine |
| orders | `order_date` not in the future | Quarantine |
| orders | `customer_id` exists in customers | Quarantine (orphan) |
| order_items | `quantity > 0` | Quarantine |
| payments | `amount >= 0` and valid method | Quarantine |

Every quarantined row stores: source table, rejection reason, original record and timestamp, so nothing is lost silently.

---

## 9. Key Engineering Features

- **Incremental ingestion** with Auto Loader checkpoints (no full reloads) ✅
- **Idempotent writes** using Delta `MERGE`, so reruns do not create duplicates ✅
- **SCD Type 2** for customer history with point-in-time joins in the fact table ✅
- **Quarantine pattern** with reason codes and a replay process ✅
- **Schema evolution** handling with rescued data and alerts ✅
- **Late-arriving data** handled through merge on business key and targeted aggregate refresh ✅
- **Cross-layer reconciliation** (Bronze = Silver + Quarantine + Duplicates) ✅
- **Audit, DQ and freshness tracking** in `ops` tables ✅
- **PII vault pattern** with masking and role-based access ✅
- **Delta recovery:** time travel, `RESTORE`, `OPTIMIZE`, clustering, `VACUUM` ✅
- **Backfill and parameterized runs** ✅
- **Reusable utilities** and unit-tested logic ✅

---

## 10. Governance, Privacy and Security

Full detail: [business case document](docs/BUSINESS_CASE_AND_PRODUCTION_DESIGN.md), sections 9 to 11.

### Governance ✅
- Unity Catalog layout: `bronze`, `silver`, `gold`, `quarantine`, `restricted`, `ops`
- Table and column comments, classification tags (`sensitivity`, `layer`, `domain`), documented ownership
- Data dictionary, data contracts per source, retention policy
- Lineage captured by Unity Catalog (screenshot in `docs/screenshots/`)

### Privacy and masking ✅
| Column | Treatment in Gold |
|---|---|
| Name | Pseudonymized or removed |
| Email | Masked, or salted hash for joins |
| Phone | Last 4 digits only |
| Address | Generalized to city / region |
| Date of birth | Age band |
| Card data | Full card number never ingested; last 4 not exposed to analysts |

- Customer PII is split into `restricted.customer_pii`; Gold only carries masked or derived attributes
- Right-to-erasure procedure with `VACUUM` follow-up (time travel keeps old versions until vacuumed)

### Security
| Control | Status |
|---|---|
| Least-privilege grants by role (`data_engineers`, `data_analysts`, `bi_service_principal`, `privacy_officer`) | ✅ scripted in `security/grants.sql` |
| No secrets in code or Git, `.gitignore` rules | ✅ |
| Entra ID SSO and group sync, service principals | 📐 |
| Key Vault-backed secrets | 📐 |
| Private endpoints, VNet injection, firewall rules | 📐 |
| Customer-managed encryption keys | 📐 |
| Audit log integration (Log Analytics) | 📐 |

---

## 11. Performance Optimization

Each item is measured before and after; results are recorded in `docs/performance_results.md`.

| Technique | Applied to |
|---|---|
| Optimized writes, auto compaction, scheduled `OPTIMIZE` | All large tables |
| Liquid clustering (or Z-ORDER) | `fact_sales` on `date_key`, `store_key` |
| Broadcast joins for small dimensions, AQE | Silver to Gold joins |
| Incremental processing instead of full reload | All layers |
| Pre-aggregation | `agg_daily_store_sales` |
| Merge condition pruning | Silver and Gold merges |
| Explicit column selection, no Python UDFs | All transformations |
| `VACUUM` with explicit retention | Storage control |

---

## 12. Orchestration

A single Databricks Workflow job runs the pipeline with task dependencies:

```
setup_check
    └── bronze (6 tasks, parallel)
            └── silver (dimensions first, then transactions)
                    └── gold (dimensions → fact → aggregate)
                            └── quality_and_reconciliation_checks
                                    └── maintenance (OPTIMIZE, VACUUM)
```

- Job parameters: `ENV`, `start_date`, `end_date` (supports backfill)
- Task retries for transient failures; downstream tasks blocked on upstream failure
- Failure notifications
- Optional daily schedule
- Job definition exported to `workflows/retail_pipeline_job.json`

---

## 13. Observability and Reliability

| `ops` table | Purpose |
|---|---|
| `pipeline_runs` | Run status, duration, trigger |
| `table_audit` | Rows read, written, rejected, deduplicated per table |
| `dq_results` | Pass and fail counts per rule |
| `freshness` | Latest data versus expected arrival |
| `privacy_requests` | Erasure request tracking |

**Checks every run:** reconciliation across layers, freshness, volume anomaly, quarantine rate, duplicate rate, referential integrity of Gold.

**Recovery options:** retry, resume from checkpoint, replay from Bronze, quarantine replay, Delta `RESTORE`, parameterized backfill.

A failure-handling [runbook](docs/runbook.md) documents symptom, cause, check and fix for each failure type.

---

## 14. Testing and CI/CD

- **Unit tests (`pytest`):** data quality functions, masking functions, SCD Type 2 logic ✅
- **Data tests:** key uniqueness, not-null, accepted values, referential integrity ✅
- **Integration test:** small dataset with known expected output; rerun to prove idempotency ✅
- **Reconciliation test:** source totals versus Gold totals ✅
- **CI:** GitHub Actions runs linting and unit tests on every pull request 🧪
- **Environments:** `ENV` parameter drives dev and prod schemas ✅; separate workspaces and Databricks Asset Bundles deployment 📐

---

## 15. How to Run

### Prerequisites
- A free [Databricks Free Edition](https://www.databricks.com/learn/free-edition) account
- A GitHub account

### Steps

1. Clone the repo and import it into your Databricks workspace using Git folders (Repos).
2. Run `notebooks/00_setup/00_create_catalog_schemas_volumes.py`.
3. Run `data_generation/generate_retail_data.py` to create the first batch of files in the landing Volume.
4. Run the Bronze, Silver and Gold notebooks in order, or trigger the Workflow job.
5. Generate another batch and rerun to see incremental loads and SCD Type 2 in action.
6. Query the Gold tables using `sql/analytics_queries.sql`.
7. Run the notebooks in `06_demo_scenarios/` to see duplicates, late data, schema drift, bad records, `RESTORE` and an erasure request handled.
8. Run `pytest tests/` for unit tests.

> Everything runs on free tooling. No paid cloud resources are required.

---

## 16. Sample Queries

```sql
-- Daily sales by store
SELECT d.full_date, s.store_name, SUM(f.net_amount) AS total_sales
FROM gold.fact_sales f
JOIN gold.dim_date  d ON f.date_key  = d.date_key
JOIN gold.dim_store s ON f.store_key = s.store_key
GROUP BY d.full_date, s.store_name
ORDER BY d.full_date, total_sales DESC;

-- Top 10 products by revenue
SELECT p.product_name, p.category, SUM(f.net_amount) AS revenue
FROM gold.fact_sales f
JOIN gold.dim_product p ON f.product_key = p.product_key
GROUP BY p.product_name, p.category
ORDER BY revenue DESC
LIMIT 10;

-- Customer history (SCD Type 2)
SELECT customer_id, city, effective_from, effective_to, is_current
FROM gold.dim_customer
WHERE customer_id = '<sample_id>'
ORDER BY effective_from;
```

---

## 17. Results and Screenshots

> Add these as you build. Real numbers only.

- Total records ingested per entity: `___`
- Records quarantined and top rejection reasons: `___`
- Duplicates removed: `___`
- Customers with history changes captured by SCD Type 2: `___`
- End-to-end pipeline runtime: `___`
- Reconciliation result per run (balanced / not balanced): `___`
- Performance improvements (see `docs/performance_results.md`): `___`

Screenshots to include in `docs/screenshots/`:
- Workflow run graph (all tasks green)
- Bronze, Silver and Gold tables in Catalog Explorer
- Delta table history (`DESCRIBE HISTORY`)
- Quarantine table sample
- Audit table output

---

## 18. Challenges and Learnings

> Write this section in your own words from real issues you hit. Examples of the format:

| Challenge | What happened | How I solved it |
|---|---|---|
| `___` | `___` | `___` |
| `___` | `___` | `___` |
| `___` | `___` | `___` |

---

## 19. Implementation Status

Update this table honestly as you build.

| Area | Status |
|---|---|
| Bronze, Silver, Gold pipelines | ☐ |
| SCD Type 2 and point-in-time join | ☐ |
| Quarantine and replay | ☐ |
| Reconciliation and audit tables | ☐ |
| PII vault and masking | ☐ |
| Grants scripted | ☐ |
| Performance measurements | ☐ |
| Workflow with retries and notifications | ☐ |
| Unit and integration tests | ☐ |
| Runbook and data dictionary | ☐ |
| Azure-only items (Key Vault, private networking, Entra ID) | 📐 documented only |

---

## 20. Future Improvements

- Add a streaming ingestion path
- Add Great Expectations or a similar framework for data quality
- Add CI checks with GitHub Actions
- Connect a Power BI dashboard to the Gold layer
- Extend with a CDC source (see Project 2)
- Add returns and inventory entities
- Declarative pipelines (Delta Live Tables / Lakeflow) version of the same flow for comparison
- Cost-per-run tracking

---

## 21. Author

**Sanket Nadargi**
Data Engineer | Azure Databricks, PySpark, SQL, Delta Lake
Pune, India

- GitHub: `<your-link>`
- LinkedIn: `<your-link>`
