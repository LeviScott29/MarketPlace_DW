"""
Synthetic data generator for a multi-seller e-commerce marketplace.
Produces the four source systems for a Snowflake + dbt medallion project:
  - OLTP tables (customers, sellers, categories, products, orders, order_items, payments)
  - Clickstream web events (JSON lines)  -> bronze VARIANT source
  - Payment processor settlements (CSV)   -> reconciliation source
  - Marketing ad spend (CSV)              -> attribution source

Intentional data-quality issues are injected so the SILVER layer has real work to do:
  * duplicate customer rows with a later updated_at (SCD2 / dedup practice)
  * product price changes over time (SCD2 practice)
  * nulls in email/phone, inconsistent country/state casing
  * a few payments that don't reconcile with order totals
  * anonymous (null customer_id) web events

Scale is controlled by the CONFIG block. Defaults produce a realistic sample
(~2k customers, ~12k orders, ~30k line items, ~40k web events). Crank the numbers
up to prove you can handle volume.
"""

import json
import random
import os
from datetime import datetime, timedelta
import pandas as pd
from faker import Faker

fake = Faker()
Faker.seed(42)
random.seed(42)

# ------------------------- CONFIG (scale here) -------------------------
N_CUSTOMERS   = 2000
N_SELLERS     = 150
N_PRODUCTS    = 600
N_ORDERS      = 12000
N_WEB_EVENTS  = 40000
START         = datetime(2023, 1, 1)
END           = datetime(2024, 12, 31)
OUT           = "marketplace_data"
# ----------------------------------------------------------------------

os.makedirs(OUT, exist_ok=True)

def rand_ts(start=START, end=END):
    delta = end - start
    return start + timedelta(seconds=random.randint(0, int(delta.total_seconds())))

COUNTRY_VARIANTS = ["US", "us", "USA", "United States", "U.S."]  # inconsistent on purpose
STATES = ["CA", "ca", "NY", "Ny", "TX", "tx", "FL", "WA", "IL", "GA"]
CHANNELS = ["google_ads", "meta_ads", "tiktok_ads", "email"]
PAY_METHODS = ["credit_card", "paypal", "apple_pay", "gift_card"]
ORDER_STATUS = ["delivered", "delivered", "delivered", "shipped", "processing", "cancelled", "returned"]

# ---------- categories (with a parent hierarchy) ----------
parents = ["Electronics", "Home", "Fashion", "Beauty", "Sports", "Toys", "Books", "Garden"]
categories = []
cid = 1
for p in parents:
    parent_id = cid
    categories.append({"category_id": cid, "category_name": p, "parent_category_id": None})
    cid += 1
    for _ in range(random.randint(3, 6)):
        categories.append({
            "category_id": cid,
            "category_name": f"{p} - {fake.word().capitalize()}",
            "parent_category_id": parent_id,
        })
        cid += 1
leaf_cat_ids = [c["category_id"] for c in categories if c["parent_category_id"] is not None]

# ---------- sellers ----------
sellers = []
for sid in range(1, N_SELLERS + 1):
    sellers.append({
        "seller_id": sid,
        "seller_name": fake.company(),
        "seller_state": random.choice(STATES),
        "seller_joined_date": rand_ts(START, END - timedelta(days=200)).date().isoformat(),
    })

# ---------- products (base row) ----------
products = []
for pid in range(1, N_PRODUCTS + 1):
    base = round(random.uniform(5, 500), 2)
    products.append({
        "product_id": pid,
        "product_name": fake.catch_phrase()[:60],
        "category_id": random.choice(leaf_cat_ids),
        "seller_id": random.randint(1, N_SELLERS),
        "unit_price": base,
        "cost": round(base * random.uniform(0.4, 0.75), 2),
        "launch_date": rand_ts(START, END - timedelta(days=100)).date().isoformat(),
        "updated_at": START.isoformat(sep=" "),
    })

# inject product PRICE CHANGES over time -> a second row per changed product (SCD2 practice)
price_changed = random.sample(range(1, N_PRODUCTS + 1), k=N_PRODUCTS // 5)
for pid in price_changed:
    p = products[pid - 1]
    new_row = dict(p)
    new_row["unit_price"] = round(p["unit_price"] * random.uniform(0.85, 1.25), 2)
    new_row["updated_at"] = rand_ts(START + timedelta(days=120), END).isoformat(sep=" ")
    products.append(new_row)

# ---------- customers ----------
customers = []
for c in range(1, N_CUSTOMERS + 1):
    signup = rand_ts(START, END)
    customers.append({
        "customer_id": c,
        "first_name": fake.first_name(),
        "last_name": fake.last_name(),
        # ~6% null emails, ~12% null phones on purpose
        "email": None if random.random() < 0.06 else fake.email(),
        "phone": None if random.random() < 0.12 else fake.phone_number(),
        "country": random.choice(COUNTRY_VARIANTS),
        "state": random.choice(STATES),
        "city": fake.city(),
        "signup_date": signup.date().isoformat(),
        "updated_at": signup.isoformat(sep=" "),
    })

# inject DUPLICATE customer rows with a later updated_at (address/name change) -> dedup + SCD2
dupe_ids = random.sample(range(1, N_CUSTOMERS + 1), k=N_CUSTOMERS // 10)
for c in dupe_ids:
    row = dict(customers[c - 1])
    row["city"] = fake.city()
    row["state"] = random.choice(STATES)
    row["updated_at"] = rand_ts(datetime.strptime(row["signup_date"], "%Y-%m-%d"), END).isoformat(sep=" ")
    customers.append(row)

# ---------- orders + order_items + payments ----------
orders, order_items, payments = [], [], []
oi_id, pay_id = 1, 1
for oid in range(1, N_ORDERS + 1):
    cust = random.randint(1, N_CUSTOMERS)
    ots = rand_ts()
    status = random.choice(ORDER_STATUS)
    ship_ts = (ots + timedelta(days=random.randint(1, 4))) if status in ("shipped", "delivered", "returned") else None
    deliver_ts = (ots + timedelta(days=random.randint(3, 10))) if status in ("delivered", "returned") else None
    orders.append({
        "order_id": oid,
        "customer_id": cust,
        "order_status": status,
        "order_ts": ots.isoformat(sep=" "),
        "ship_ts": ship_ts.isoformat(sep=" ") if ship_ts else None,
        "delivery_ts": deliver_ts.isoformat(sep=" ") if deliver_ts else None,
        "updated_at": (deliver_ts or ship_ts or ots).isoformat(sep=" "),
    })

    order_total = 0.0
    for _ in range(random.randint(1, 4)):
        pid = random.randint(1, N_PRODUCTS)
        base_prod = products[pid - 1]
        qty = random.randint(1, 3)
        unit = base_prod["unit_price"]
        disc = round(random.choice([0, 0, 0, 0.1, 0.15, 0.2]) * unit, 2)
        line_total = round((unit - disc) * qty, 2)
        order_total += line_total
        order_items.append({
            "order_item_id": oi_id,
            "order_id": oid,
            "product_id": pid,
            "seller_id": base_prod["seller_id"],
            "quantity": qty,
            "unit_price": unit,
            "discount": disc,
            "line_total": line_total,
        })
        oi_id += 1

    if status != "cancelled":
        # ~3% of payments deliberately mismatch the order total (reconciliation practice)
        paid = order_total if random.random() > 0.03 else round(order_total * random.uniform(0.8, 1.2), 2)
        payments.append({
            "payment_id": pay_id,
            "order_id": oid,
            "payment_method": random.choice(PAY_METHODS),
            "amount": round(paid, 2),
            "payment_ts": ots.isoformat(sep=" "),
            "status": "refunded" if status == "returned" else "captured",
        })
        pay_id += 1

# ---------- clickstream web events (JSON lines) ----------
event_types = ["page_view", "page_view", "page_view", "add_to_cart", "checkout_start", "purchase"]
devices = ["mobile", "desktop", "tablet"]
web_events = []
for e in range(1, N_WEB_EVENTS + 1):
    et = random.choice(event_types)
    # ~35% anonymous (no customer_id) — funnel/identity-stitch practice
    cust = None if random.random() < 0.35 else random.randint(1, N_CUSTOMERS)
    web_events.append({
        "event_id": f"evt_{e:08d}",
        "event_ts": rand_ts().isoformat(sep=" "),
        "session_id": f"sess_{random.randint(1, N_WEB_EVENTS // 3):07d}",
        "customer_id": cust,
        "event_type": et,
        "product_id": random.randint(1, N_PRODUCTS) if et != "page_view" else None,
        "page_url": fake.uri_path(),
        "device": random.choice(devices),
        "utm_campaign": random.choice([None, "spring_sale", "retargeting", "brand", "new_user"]),
    })

# ---------- payment processor settlements (separate system) ----------
settlements = []
for p in payments:
    if random.random() < 0.98:  # ~2% of app payments never appear at processor (recon gap)
        fee = round(p["amount"] * 0.029 + 0.30, 2)
        settlements.append({
            "settlement_id": f"py_{p['payment_id']:08d}",
            "order_ref": p["order_id"],
            "gross_amount": p["amount"],
            "processor_fee": fee,
            "net_amount": round(p["amount"] - fee, 2),
            "settled_date": p["payment_ts"][:10],
            "status": p["status"],
        })

# ---------- marketing ad spend (daily by campaign/channel) ----------
campaigns = [("c001", "spring_sale"), ("c002", "retargeting"), ("c003", "brand"), ("c004", "new_user")]
ad_spend = []
d = START
while d <= END:
    for cid_, cname in campaigns:
        for ch in CHANNELS:
            if random.random() < 0.5:
                impr = random.randint(1000, 200000)
                clicks = int(impr * random.uniform(0.005, 0.05))
                spend = round(clicks * random.uniform(0.3, 2.5), 2)
                ad_spend.append({
                    "spend_date": d.date().isoformat(),
                    "campaign_id": cid_,
                    "campaign_name": cname,
                    "channel": ch,
                    "impressions": impr,
                    "clicks": clicks,
                    "spend": spend,
                })
    d += timedelta(days=1)

# ---------- write everything ----------
def dump_csv(rows, name):
    pd.DataFrame(rows).to_csv(f"{OUT}/{name}.csv", index=False)
    return len(rows)

counts = {}
counts["categories"]  = dump_csv(categories, "categories")
counts["sellers"]     = dump_csv(sellers, "sellers")
counts["products"]    = dump_csv(products, "products")
counts["customers"]   = dump_csv(customers, "customers")
counts["orders"]      = dump_csv(orders, "orders")
counts["order_items"] = dump_csv(order_items, "order_items")
counts["payments"]    = dump_csv(payments, "payments")
counts["settlements"] = dump_csv(settlements, "payment_settlements")
counts["ad_spend"]    = dump_csv(ad_spend, "ad_spend")

with open(f"{OUT}/web_events.jsonl", "w") as f:
    for ev in web_events:
        f.write(json.dumps(ev) + "\n")
counts["web_events"] = len(web_events)

print("Row counts:")
for k, v in counts.items():
    print(f"  {k:14s} {v:>7,}")
