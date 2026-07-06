# Marketplace dataset — source files for the medallion project

Four simulated source systems. Load each into a **bronze / RAW** schema in Snowflake,
then clean and model with dbt (silver → gold).

## Files

| File | Source system | Grain | Notes |
|------|---------------|-------|-------|
| `customers.csv` | OLTP | one row per customer version | contains duplicate `customer_id`s with later `updated_at` (SCD2 / dedup) + null emails/phones + inconsistent country/state casing |
| `sellers.csv` | OLTP | one row per seller | |
| `categories.csv` | OLTP | one row per category | self-referencing `parent_category_id` hierarchy |
| `products.csv` | OLTP | one row per product version | price changes create extra rows with later `updated_at` (SCD2) |
| `orders.csv` | OLTP | one row per order | statuses: delivered/shipped/processing/cancelled/returned |
| `order_items.csv` | OLTP | one row per line item | **primary fact grain** |
| `payments.csv` | OLTP | one row per payment | ~3% intentionally mismatch order totals |
| `payment_settlements.csv` | Payment processor | one row per settlement | ~2% of app payments missing here (reconciliation gap) |
| `web_events.jsonl` | Clickstream | one row per event | JSON lines → load to VARIANT; ~35% anonymous (null customer_id) |
| `ad_spend.csv` | Marketing | one row per campaign/channel/day | powers ROAS |

## Deliberate data-quality issues (silver has to fix these)
- Duplicate customer & product rows (dedup on PK + latest `updated_at`)
- Null emails/phones; inconsistent `country` ("US"/"usa"/"United States") and `state` casing
- Payments that don't reconcile with order totals; settlements missing for some payments
- Anonymous web events with null `customer_id`

## Snowflake load quickstart (bronze)
```sql
CREATE DATABASE IF NOT EXISTS MARKETPLACE;
CREATE SCHEMA IF NOT EXISTS MARKETPLACE.RAW;
CREATE OR REPLACE FILE FORMAT ff_csv  TYPE=csv FIELD_OPTIONALLY_ENCLOSED_BY='"' SKIP_HEADER=1 NULL_IF=('','NULL');
CREATE OR REPLACE FILE FORMAT ff_json TYPE=json STRIP_OUTER_ARRAY=false;
CREATE OR REPLACE STAGE raw_stage;

-- PUT file://.../marketplace_data/*.csv @raw_stage;   (run from SnowSQL)

CREATE OR REPLACE TABLE RAW.customers ( ... );   -- one typed table per CSV
COPY INTO RAW.customers FROM @raw_stage/customers.csv FILE_FORMAT=ff_csv;

-- Clickstream lands as raw VARIANT — parse it in silver, not here:
CREATE OR REPLACE TABLE RAW.web_events (v VARIANT, _loaded_at TIMESTAMP DEFAULT current_timestamp());
COPY INTO RAW.web_events (v) FROM @raw_stage/web_events.jsonl FILE_FORMAT=ff_json;
```

## Regenerate / scale up
`generate_marketplace_data.py` is included. Edit the CONFIG block (N_CUSTOMERS,
N_ORDERS, N_WEB_EVENTS…) and rerun to produce millions of rows.
