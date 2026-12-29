# Databricks notebook source
# Create a managed volume for source files

spark.sql("""
CREATE VOLUME IF NOT EXISTS
supply_chain.bronze.source_files
""")

# Verify volume

spark.sql("""
SHOW VOLUMES IN supply_chain.bronze
""").show(truncate=False)

# COMMAND ----------

import random
import pandas as pd

# Fixed seed for reproducibility
random.seed(42)

# Source data storage path
BASE_PATH = "/Volumes/supply_chain/bronze/source_files"

countries = [
    "Sweden",
    "Germany",
    "Finland",
    "Poland",
    "USA",
    "China",
    "India"
]

suppliers = []

for i in range(1, 51):
    suppliers.append({
        "supplier_id": f"SUP{i:03d}",
        "supplier_name": f"Industrial Supplier {i}",
        "country": random.choice(countries),
        "lead_time_days": random.randint(3, 30),
        "supplier_rating": round(random.uniform(2.5, 5.0), 2)
    })

suppliers_df = pd.DataFrame(suppliers)

# Save source file
suppliers_df.to_csv(
    f"{BASE_PATH}/suppliers.csv",
    index=False
)

print("Total suppliers:", len(suppliers_df))

display(suppliers_df.head(10))

# COMMAND ----------

random.seed(43)

categories = [
    "Drilling Equipment",
    "Hydraulic Systems",
    "Mining Components",
    "Safety Equipment",
    "Spare Parts",
    "Electrical Components"
]

products = []

for i in range(1, 501):
    products.append({
        "product_id": f"PRD{i:04d}",
        "product_name": f"Industrial Product {i}",
        "category": random.choice(categories),
        "supplier_id": f"SUP{random.randint(1, 50):03d}",
        "unit_price": round(random.uniform(50, 25000), 2),
        "currency": "SEK",
        "weight_kg": round(random.uniform(0.5, 500), 2)
    })

products_df = pd.DataFrame(products)

products_df.to_csv(
    f"{BASE_PATH}/products.csv",
    index=False
)

print("Total products:", len(products_df))

display(products_df.head(10))

# COMMAND ----------

from datetime import datetime, timedelta

random.seed(44)

start_date = datetime(2026, 1, 1)

orders = []

for i in range(1, 10001):

    order_date = start_date + timedelta(
        days=random.randint(0, 330)
    )

    orders.append({
        "order_id": f"ORD{i:05d}",
        "product_id": f"PRD{random.randint(1, 500):04d}",
        "quantity": random.randint(1, 100),
        "order_date": order_date.strftime("%Y-%m-%d"),
        "order_status": random.choice([
            "Completed",
            "Pending",
            "Cancelled",
            "Processing"
        ]),
        "warehouse": random.choice([
            "Orebro",
            "Stockholm",
            "Gothenburg",
            "Frankfurt",
            "Helsinki"
        ])
    })

orders_df = pd.DataFrame(orders)

# Introduce missing values intentionally
orders_df.loc[0:49, "quantity"] = None

# Introduce duplicate records intentionally
orders_df = pd.concat(
    [orders_df, orders_df.head(100)],
    ignore_index=True
)

# Save source file
orders_df.to_csv(
    f"{BASE_PATH}/orders.csv",
    index=False
)

print("Total order records:", len(orders_df))
print("Missing quantities:", orders_df["quantity"].isna().sum())
print("Duplicate records:", orders_df.duplicated().sum())

display(orders_df.head(10))

# COMMAND ----------

random.seed(45)

# Select unique completed orders
completed_orders = orders_df.drop_duplicates(
    subset=["order_id"]
)

completed_orders = completed_orders[
    completed_orders["order_status"] == "Completed"
]

shipments = []

for i, (_, order) in enumerate(
    completed_orders.iterrows(), start=1
):

    order_date = datetime.strptime(
        order["order_date"], "%Y-%m-%d"
    )

    expected_date = order_date + timedelta(days=14)

    actual_date = order_date + timedelta(
        days=random.randint(5, 25)
    )

    shipments.append({
        "shipment_id": f"SHP{i:05d}",
        "order_id": order["order_id"],
        "expected_delivery_date": expected_date.strftime("%Y-%m-%d"),
        "actual_delivery_date": actual_date.strftime("%Y-%m-%d"),
        "carrier": random.choice([
            "DHL",
            "UPS",
            "DB Schenker",
            "FedEx"
        ]),
        "shipment_status": "Delivered"
    })

shipments_df = pd.DataFrame(shipments)

# Save as newline-delimited JSON
shipments_df.to_json(
    f"{BASE_PATH}/shipments.json",
    orient="records",
    lines=True
)

print("Total shipments:", len(shipments_df))

display(shipments_df.head(10))

# COMMAND ----------

random.seed(46)

warehouses = [
    "Orebro",
    "Stockholm",
    "Gothenburg",
    "Frankfurt",
    "Helsinki"
]

inventory = []

inventory_id = 1

for product_id in products_df["product_id"]:

    for warehouse in warehouses:

        inventory.append({
            "inventory_id": f"INV{inventory_id:05d}",
            "product_id": product_id,
            "warehouse": warehouse,
            "stock_quantity": random.randint(0, 1000),
            "reorder_level": random.randint(50, 200),
            "reserved_quantity": random.randint(0, 100),
            "last_updated": "2026-12-28"
        })

        inventory_id += 1

inventory_df = pd.DataFrame(inventory)

inventory_df.to_csv(
    f"{BASE_PATH}/inventory.csv",
    index=False
)

print("Total inventory records:", len(inventory_df))

display(inventory_df.head(10))

# COMMAND ----------

display(dbutils.fs.ls(BASE_PATH))