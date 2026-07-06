# Marketplace Data Warehouse — Architecture Design

A production-style batch data platform for a multi-seller e-commerce marketplace,
built on **Snowflake** and **dbt** using the **medallion architecture**
(bronze → silver → gold).

> Status: design document. This describes the target system, the source data, the
> data model, and the engineering practices that make it production-grade. It is
> intended as the reference doc for a portfolio / resume project.

---

## 1. Goals

Design and build a batch data warehouse that ingests several heterogeneous source
systems, cleans and conforms them, and serves an analytics-ready dimensional model.

The project is deliberately scoped to demonstrate the skills that distinguish
production data engineering from a `SELECT *` demo:

- Ingestion from multiple, differently-shaped sources (relational, semi-structured JSON, flat files)
- Medallion layering with a clean mapping onto dbt's own conventions
- Slowly Changing Dimensions (SCD Type 2) done correctly
- Idempotent, incremental fact loading
- Data quality testing, source freshness, and reconciliation
- Orchestration, environments, and CI/CD
- Cost and access governance in Snowflake

No live streaming is required — everything runs as scheduled batch.

---

## 2. Domain: multi-seller e-commerce marketplace

The domain is an online marketplace (think Etsy / Mercado Libre / Amazon marketplace):
customers buy products listed by many independent sellers.

This domain was chosen because it is:

- **Immediately understood** by reviewers — no domain glossary needed.
- **Naturally multi-source** — a transactional app DB, a web clickstream, a payment
  processor, and a marketing platform.
- **Genuinely dimensional** — customers, products, sellers, dates, campaigns, with
  real slowly-changing attributes (addresses, prices).
- **Realistically messy** — duplicates, nulls, inconsistent formatting, and
  payments that don't reconcile.
- **Arbitrarily scalable** — the clickstream alone can be scaled to tens of millions
  of rows to demonstrate volume handling.

---

## 3. High-level architecture

```mermaid
flowchart TD
    subgraph SRC[Source systems]
        A[OLTP application DB]
        B[Web clickstream JSON]
        C[Payment processor exports]
        D[Marketing ad spend CSV]
    end

    A --> ING[Ingestion / EL<br/>Airbyte, Snowflake stages, Snowpipe]
    B --> ING
    C --> ING
    D --> ING

    ING --> BRONZE[Bronze / RAW<br/>raw, append-only, VARIANT, load metadata]
    BRONZE --> SILVER[Silver<br/>staging + intermediate: clean, typed, deduped, SCD2]
    SILVER --> GOLD[Gold<br/>star schema: dims, facts, reporting marts]
    GOLD --> BI[Serving / BI<br/>dashboards, ad-hoc SQL]

    subgraph X[Cross-cutting]
        ORCH[Orchestration: Dagster / Airflow]
        DBT[dbt build: models, snapshots, tests, docs]
        CI[CI/CD: GitHub Actions + sqlfluff]
        OBS[Observability: dbt tests, freshness, Elementary]
    end
```

Data flows top-to-bottom through the medallion layers. The cross-cutting concerns
(orchestration, dbt, CI/CD, observability) wrap the transform and serving stages.

---

## 4. Source systems

Four sources, each with a deliberately different shape.

| # | Source | Format | Extract pattern | Purpose in the project |
|---|--------|--------|-----------------|------------------------|
| 1 | OLTP application DB | Relational (Postgres-style) | Daily incremental via `updated_at` watermark | Transactional backbone; SCD2 source |
| 2 | Web clickstream | Semi-structured JSON files | File drop → stage → `COPY INTO` VARIANT | Volume + JSON parsing; funnel mart |
| 3 | Payment processor | Flat file (CSV) exports | Scheduled file export | Reconciliation against OLTP payments |
| 4 | Marketing / ad spend | CSV from ad platforms | Daily export | Attribution / ROAS mart |

**OLTP entities:** `customers`, `sellers`, `categories`, `products`, `orders`,
`order_items`, `payments`.

**Clickstream events:** `page_view`, `add_to_cart`, `checkout_start`, `purchase`,
each with a `session_id` and (sometimes) a `customer_id`.

---

## 5. Technology stack

| Layer | Tool(s) | Why |
|-------|---------|-----|
| Landing zone | S3 / GCS / Azure Blob | Raw files land before Snowflake ingests |
| Ingestion (EL) | Airbyte or Fivetran (DB); Snowflake stages + `COPY INTO` / Snowpipe (files) | Managed connectors for the DB, native loading for files |
| Warehouse | Snowflake | Separation of storage/compute; per-workload virtual warehouses |
| Transformation | dbt (Core or Cloud) | Version-controlled SQL modeling, tests, docs, lineage |
| Orchestration | Dagster or Airflow | Dependency-aware scheduling, retries, alerting |
| Data quality / observability | dbt tests, dbt-expectations, Elementary | Assertions + freshness + anomaly detection |
| CI/CD | GitHub Actions + sqlfluff | `dbt build` on PRs against a CI schema; linting |
| BI / serving | Superset / Metabase / Power BI / Tableau | Dashboards on gold marts |

**Snowflake compute design:** separate virtual warehouses for **loading**,
**transforming**, and **BI**, each with auto-suspend / auto-resume, so cost and
contention are isolated per workload.

---

## 6. Medallion architecture mapped to dbt

Medallion (bronze/silver/gold) and dbt's own layering (staging/intermediate/marts)
overlap but are not identical. This project uses the following mapping:

| Medallion layer | Snowflake schema | dbt concept | Responsibility |
|-----------------|------------------|-------------|----------------|
| **Bronze** | `RAW` | `sources` (+ freshness) | Land data exactly as received. JSON in `VARIANT`. Append-only. Ingestion metadata (`_loaded_at`, `_source_file`, `_batch_id`). **No business logic.** |
| **Silver** | `STAGING`, `INTERMEDIATE` | `staging/` + `intermediate/` models; `snapshots/` | `stg_*` = 1:1 cleaned (rename, cast, trim, dedupe on PK + latest `updated_at`, parse VARIANT). `int_*` = joins/enrichment, conformed dimensions, surrogate keys. Snapshots apply SCD2. |
| **Gold** | `MARTS` | `marts/` models | Dimensional model (`dim_*`, `fct_*`) + reporting/aggregate marts. Materialized as tables; large facts as `incremental`. |

**Layering rules**

- Bronze is loaded by the EL tool; dbt only *declares* it as sources.
- Staging models are views/ephemeral, exactly one per raw table.
- Intermediate models are where joins and business logic live — never in staging, never in marts.
- Marts are the only layer BI reads.

---

## 7. Data model (gold star schema)

```mermaid
erDiagram
    DIM_CUSTOMER ||--o{ FCT_ORDER_ITEMS : places
    DIM_PRODUCT  ||--o{ FCT_ORDER_ITEMS : sold_as
    DIM_SELLER   ||--o{ FCT_ORDER_ITEMS : fulfilled_by
    DIM_DATE     ||--o{ FCT_ORDER_ITEMS : ordered_on
    DIM_CATEGORY ||--o{ DIM_PRODUCT : classifies
    DIM_CUSTOMER ||--o{ FCT_PAYMENTS : pays
    DIM_DATE     ||--o{ FCT_PAYMENTS : settled_on
    DIM_CUSTOMER ||--o{ FCT_WEB_EVENTS : generates
    DIM_PRODUCT  ||--o{ FCT_WEB_EVENTS : viewed_in
    DIM_CAMPAIGN ||--o{ FCT_AD_SPEND : spends_on
    DIM_DATE     ||--o{ FCT_AD_SPEND : spent_on
```

### Dimensions

| Dimension | Type | Notes |
|-----------|------|-------|
| `dim_customer` | SCD Type 2 | Tracks address/name changes over time |
| `dim_product` | SCD Type 2 | Tracks price changes over time |
| `dim_seller` | Type 1 | |
| `dim_category` | Type 1 | Self-referencing parent/child hierarchy |
| `dim_date` | Static | Generated calendar (day grain) |
| `dim_payment_method` | Type 1 | |
| `dim_campaign` | Type 1 | |

### Facts

| Fact | Grain | Materialization |
|------|-------|-----------------|
| `fct_order_items` | one row per order line item | table (primary fact) |
| `fct_payments` | one row per settled payment / refund | table |
| `fct_web_events` | one row per web event | **incremental** (largest table) |
| `fct_ad_spend` | one row per campaign / channel / day | table |

### Reporting marts (built on the facts)

| Mart | Answers |
|------|---------|
| `customer_ltv` | Lifetime value + RFM segments per customer |
| `daily_revenue` | Revenue, orders, AOV by day |
| `product_performance` | Units, revenue, margin, return rate by product |
| `funnel_conversion` | view → cart → checkout → purchase rates (from clickstream) |
| `marketing_attribution` | Spend, clicks, conversions, ROAS by campaign |
| `payment_reconciliation` | OLTP payments vs processor settlements; discrepancies |

---

## 8. Engineering considerations (production signals)

These are the practices that make the project "production level." Each is a
defensible talking point in an interview.

**Incremental loading & idempotency.** Extract from the OLTP DB using an `updated_at`
high-water mark. Build large facts (`fct_web_events`) as dbt `incremental` models
using a `merge` / `delete+insert` strategy keyed on a unique id, so every run is
replayable and backfills never duplicate data.

**Slowly Changing Dimensions.** Use dbt snapshots for SCD Type 2 on `customer` and
`product`. Historical orders then join to the price and address that were valid at
order time — not today's values. This is the single most common thing juniors get
wrong; getting it right is a differentiator.

**Deduplication.** In staging, dedupe with
`qualify row_number() over (partition by pk order by updated_at desc) = 1`.

**Data quality tests.** dbt generic tests — `unique` and `not_null` on keys,
`relationships` for referential integrity between facts and dimensions,
`accepted_values` on status columns — plus singular tests for business rules.
Configure **source freshness** so a stale source fails the pipeline.

**Reconciliation.** Compare OLTP `payments` against `payment_settlements` from the
processor and expose a mart of mismatches and missing settlements. Mirrors real
finance-data engineering.

**Surrogate keys & conformance.** Generate surrogate keys with
`dbt_utils.generate_surrogate_key`. Conform dimensions so `dim_customer` and
`dim_date` are shared across all facts.

**Cost & performance in Snowflake.** Auto-suspend/resume warehouses; right-size per
workload; set a clustering key on the largest fact table and be able to explain when
clustering actually helps (Snowflake auto-manages micro-partitions). Handle
late-arriving data and backfills explicitly.

---

## 9. Environments & orchestration

Three isolated environments — **dev**, **CI**, **prod** — as distinct Snowflake
databases (or schemas) and distinct dbt targets. PRs run against CI; only `main`
deploys to prod.

The production orchestration DAG:

```mermaid
flowchart LR
    E[Extract / load<br/>sources to RAW] --> SNAP[dbt snapshot<br/>SCD2 dimensions]
    SNAP --> STG[dbt run<br/>staging]
    STG --> INT[dbt run<br/>intermediate]
    INT --> MARTS[dbt run<br/>marts]
    MARTS --> TEST[dbt test<br/>+ source freshness]
    TEST --> DOCS[dbt docs generate]
```

Each task has retries with backoff and failure alerting. `dbt test` gates the run —
a failed test stops promotion and notifies.

---

## 10. Security & governance

- **Role-based access:** distinct Snowflake roles for `loader`, `transformer`, and
  `reporter`, each with least-privilege grants per schema.
- **PII protection:** dynamic **masking policies** on columns such as `email` and
  `phone`, so only privileged roles see raw values.
- **Auditability:** ingestion metadata on every bronze row; dbt lineage + docs as
  the catalog.

---

## 11. Repository structure

```
marketplace-dwh/
├── extract/                  # Python EL scripts -> S3 / Snowflake stage
├── dbt/
│   ├── models/
│   │   ├── staging/          # silver: stg_*.sql (1:1 cleaned)
│   │   ├── intermediate/     # silver: int_*.sql (joins, enrich)
│   │   └── marts/            # gold: dim_*, fct_*, reporting marts
│   ├── snapshots/            # SCD2 (customer, product)
│   ├── tests/                # singular data tests
│   ├── macros/
│   ├── sources.yml           # bronze declarations + freshness
│   └── dbt_project.yml
├── orchestration/            # Dagster / Airflow DAG definitions
├── .github/workflows/        # CI: dbt build + sqlfluff
├── docs/
│   └── architecture.md       # this document
└── README.md                 # summary, diagram, dashboard screenshots
```

---

## 12. Source data reference

The synthetic dataset simulates all four source systems.

| File | Source system | Grain | Notes |
|------|---------------|-------|-------|
| `customers.csv` | OLTP | one row per customer version | duplicate `customer_id`s with later `updated_at`; null emails/phones; inconsistent country/state casing |
| `sellers.csv` | OLTP | one row per seller | |
| `categories.csv` | OLTP | one row per category | self-referencing `parent_category_id` |
| `products.csv` | OLTP | one row per product version | price changes create extra rows with later `updated_at` |
| `orders.csv` | OLTP | one row per order | statuses: delivered/shipped/processing/cancelled/returned |
| `order_items.csv` | OLTP | one row per line item | **primary fact grain** |
| `payments.csv` | OLTP | one row per payment | ~3% intentionally mismatch order totals |
| `payment_settlements.csv` | Payment processor | one row per settlement | ~2% of app payments missing (recon gap) |
| `web_events.jsonl` | Clickstream | one row per event | JSON → VARIANT; ~35% anonymous (null `customer_id`) |
| `ad_spend.csv` | Marketing | one row per campaign/channel/day | powers ROAS |

### Deliberate data-quality issues (silver must fix these)

- Duplicate customer & product rows → dedup on PK + latest `updated_at`
- Null emails/phones; inconsistent `country` ("US"/"usa"/"United States") and `state` casing
- Payments that don't reconcile with order totals; settlements missing for some payments
- Anonymous web events with null `customer_id` → funnel analysis / identity stitching

---

## 13. Quickstart — loading bronze in Snowflake

```sql
CREATE DATABASE IF NOT EXISTS MARKETPLACE;
CREATE SCHEMA IF NOT EXISTS MARKETPLACE.RAW;

CREATE OR REPLACE FILE FORMAT ff_csv
  TYPE = csv FIELD_OPTIONALLY_ENCLOSED_BY = '"' SKIP_HEADER = 1 NULL_IF = ('','NULL');
CREATE OR REPLACE FILE FORMAT ff_json TYPE = json STRIP_OUTER_ARRAY = false;
CREATE OR REPLACE STAGE raw_stage;

-- From SnowSQL:  PUT file://.../marketplace_data/*.csv @raw_stage;

-- One typed table per CSV, then:
COPY INTO RAW.customers FROM @raw_stage/customers.csv FILE_FORMAT = ff_csv;

-- Clickstream lands as raw VARIANT; parse it in silver, not here:
CREATE OR REPLACE TABLE RAW.web_events (
  v VARIANT,
  _loaded_at TIMESTAMP DEFAULT current_timestamp()
);
COPY INTO RAW.web_events (v) FROM @raw_stage/web_events.jsonl FILE_FORMAT = ff_json;
```

To scale the dataset, edit the CONFIG block in `generate_marketplace_data.py`
(`N_CUSTOMERS`, `N_ORDERS`, `N_WEB_EVENTS`, …) and rerun.

---

## 14. How to present this on a resume

- Lead the README with the architecture diagram and one or two BI dashboard
  screenshots — that is what a reviewer sees first.
- Go **deep on one hard thing** rather than shallow on ten. Correct SCD2 + an
  idempotent incremental fact + the reconciliation mart is a stronger story than
  a pile of basic models.
- Frame bullets around outcomes and scale, e.g.:
  > Modeled a Snowflake star schema with SCD Type 2 dimensions and idempotent
  > incremental facts over ~40M clickstream events; orchestrated in Dagster with
  > dbt tests gating CI/CD.

  rather than "used Snowflake and dbt."
