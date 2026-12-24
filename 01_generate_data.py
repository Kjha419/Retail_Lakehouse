# Databricks notebook source
for s in ["retail_bronze", "retail_silver", "retail_gold"]:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS workspace.{s}")

for v in ["landing", "checkpoints"]:
    spark.sql(f"CREATE VOLUME IF NOT EXISTS workspace.retail_bronze.{v}")

spark.sql("""
CREATE TABLE IF NOT EXISTS workspace.retail_silver.orders (
  order_id BIGINT, customer_id BIGINT, product_id BIGINT, quantity INT,
  order_ts TIMESTAMP, status STRING, updated_at TIMESTAMP)
""")

spark.sql("""
CREATE TABLE IF NOT EXISTS workspace.retail_silver.customers (

  customer_id BIGINT, name STRING, city STRING, email STRING, row_hash STRING,
  effective_from TIMESTAMP, effective_to TIMESTAMP, is_current BOOLEAN)
""")

# COMMAND ----------

import csv, os, random
from datetime import datetime, timedelta

dbutils.widgets.text("day", "1")
day = int(dbutils.widgets.get("day"))
BASE = "/Volumes/workspace/retail_bronze/landing"
CITIES = ["Pune", "Bengaluru", "Hyderabad", "Chennai", "Mumbai", "Delhi"]
ORDER_COLS = ["order_id", "customer_id", "product_id", "quantity",
              "order_ts", "status", "updated_at"]

def write(entity, header, rows):
    os.makedirs(f"{BASE}/{entity}", exist_ok=True)
    with open(f"{BASE}/{entity}/{entity}_day{day}.csv", "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(header)
        w.writerows(rows)

random.seed(day)
ts = datetime(2026, 12, 1) + timedelta(days=day - 1)

ids = range(1, 501) if day == 1 else random.sample(range(1, 501), 50)
write("customers", ["customer_id", "name", "city", "email", "updated_at"],
      [[c, f"Customer {c}", random.choice(CITIES), f"user{c}@example.com",
        ts.isoformat()] for c in ids])

if day == 1:
    cats = ["Electronics", "Grocery", "Fashion", "Home"]
    write("products", ["product_id", "product_name", "category", "unit_price"],
          [[p, f"Product {p}", random.choice(cats),
            round(random.uniform(50, 5000), 2)] for p in range(1, 101)])

first = (day - 1) * 5000
orders = [[o, random.randint(1, 500), random.randint(1, 100), random.randint(1, 5),
           (ts + timedelta(seconds=random.randint(0, 86399))).isoformat(),
           "PLACED", ts.isoformat()]
          for o in range(first + 1, first + 5001)]

for row in random.sample(orders, 50):      # invalid records
    row[3] = -1

if day > 1:                                # updates to yesterday's orders
    with open(f"{BASE}/orders/orders_day{day - 1}.csv") as f:
        old = list(csv.DictReader(f))
    for r in random.sample(old, 200):
        r.update(status="DELIVERED", updated_at=ts.isoformat())
        orders.append([r[c] for c in ORDER_COLS])

orders += random.sample(orders, 100)       # duplicates
write("orders", ORDER_COLS, orders)

# COMMAND ----------

display(dbutils.fs.ls("/Volumes/workspace/retail_bronze/landing/orders"))