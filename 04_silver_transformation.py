# Databricks notebook source
from pyspark.sql import functions as F
from pyspark.sql.types import (
    IntegerType,
    DoubleType,
    DecimalType,
    DateType,
    StringType
)

CATALOG = "supply_chain"
BRONZE_SCHEMA = "bronze"
SILVER_SCHEMA = "silver"

print("Silver transformation environment ready!")

# COMMAND ----------

# Read Bronze table

suppliers_raw = spark.table(
    "supply_chain.bronze.suppliers"
)

# Apply transformations

suppliers_clean = (
    suppliers_raw
    .withColumn("supplier_id", F.upper(F.trim("supplier_id")))
    .withColumn("supplier_name", F.trim("supplier_name"))
    .withColumn("country", F.initcap(F.trim("country")))
    .withColumn("lead_time_days", F.col("lead_time_days").cast(IntegerType()))
    .withColumn("supplier_rating", F.col("supplier_rating").cast(DecimalType(3, 2)))
    .dropDuplicates(["supplier_id"])
)

# Apply data quality rules

suppliers_silver = (
    suppliers_clean
    .filter(F.col("supplier_id").isNotNull())
    .filter(F.col("lead_time_days") > 0)
    .filter(F.col("supplier_rating").between(1, 5))
    .withColumn("processed_timestamp", F.current_timestamp())
)

# Save Silver Delta table

(
    suppliers_silver.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable("supply_chain.silver.suppliers")
)

print("Bronze records:", suppliers_raw.count())
print("Silver records:", suppliers_silver.count())

display(spark.table("supply_chain.silver.suppliers").limit(10))

# COMMAND ----------

spark.table("supply_chain.silver.suppliers").printSchema()

# COMMAND ----------

# Read Bronze products

products_raw = spark.table(
    "supply_chain.bronze.products"
)

# Transform data

products_clean = (
    products_raw
    .withColumn("product_id", F.upper(F.trim("product_id")))
    .withColumn("supplier_id", F.upper(F.trim("supplier_id")))
    .withColumn("product_name", F.trim("product_name"))
    .withColumn("category", F.trim("category"))
    .withColumn("currency", F.upper(F.trim("currency")))
    .withColumn("unit_price", F.col("unit_price").cast(DecimalType(12, 2)))
    .withColumn("weight_kg", F.col("weight_kg").cast(DecimalType(10, 2)))
    .dropDuplicates(["product_id"])
    .filter(F.col("product_id").isNotNull())
    .filter(F.col("unit_price") > 0)
    .filter(F.col("weight_kg") > 0)
    .filter(F.col("currency") == "SEK")
)

# Get valid supplier IDs

valid_suppliers = (
    spark.table("supply_chain.silver.suppliers")
    .select("supplier_id")
)

# Identify products with invalid supplier IDs

invalid_products = products_clean.join(
    valid_suppliers,
    on="supplier_id",
    how="left_anti"
)

# Keep products with valid supplier relationships

products_silver = (
    products_clean.join(
        valid_suppliers,
        on="supplier_id",
        how="left_semi"
    )
    .withColumn("processed_timestamp", F.current_timestamp())
)

# Save Silver table

(
    products_silver.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable("supply_chain.silver.products")
)

print("Bronze products:", products_raw.count())
print("Invalid supplier references:", invalid_products.count())
print("Silver products:", products_silver.count())

display(
    spark.table("supply_chain.silver.products").limit(10)
)

# COMMAND ----------

orders_raw = spark.table(
    "supply_chain.bronze.orders"
)

orders_clean = (
    orders_raw
    .withColumn("order_id", F.upper(F.trim("order_id")))
    .withColumn("product_id", F.upper(F.trim("product_id")))
    .withColumn(
        "quantity",
        F.expr("try_cast(quantity AS DECIMAL(18,6))")
    )
    .withColumn(
        "order_date",
        F.expr("try_cast(order_date AS DATE)")
    )
    .withColumn("warehouse", F.trim("warehouse"))
    .withColumn("order_status", F.trim("order_status"))
    .dropDuplicates(["order_id"])
)

print("Original records:", orders_raw.count())
print("Unique records:", orders_clean.count())
print(
    "Duplicates removed:",
    orders_raw.count() - orders_clean.count()
)

# COMMAND ----------

valid_products = (
    spark.table("supply_chain.silver.products")
    .select("product_id")
    .withColumn("valid_product", F.lit(True))
)

orders_validated = (
    orders_clean
    .join(valid_products, on="product_id", how="left")
    .withColumn(
        "rejection_reason",
        F.when(
            F.col("quantity").isNull(),
            "Missing or invalid quantity"
        )
        .when(
            F.col("quantity") <= 0,
            "Non-positive quantity"
        )
        .when(
            F.col("quantity") != F.floor("quantity"),
            "Non-integer quantity"
        )
        .when(
            F.col("order_date").isNull(),
            "Invalid order date"
        )
        .when(
            F.col("valid_product").isNull(),
            "Invalid product reference"
        )
    )
    .drop("valid_product")
)

valid_orders = (
    orders_validated
    .filter(F.col("rejection_reason").isNull())
    .drop("rejection_reason")
    .withColumn("quantity", F.col("quantity").cast(IntegerType()))
    .withColumn("processed_timestamp", F.current_timestamp())
)

invalid_orders = (
    orders_validated
    .filter(F.col("rejection_reason").isNotNull())
    .withColumn("quarantine_timestamp", F.current_timestamp())
)

print("Valid orders:", valid_orders.count())
print("Quarantined orders:", invalid_orders.count())

# COMMAND ----------

# Save valid orders

(
    valid_orders.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable("supply_chain.silver.orders")
)

# Save rejected orders for auditing

(
    invalid_orders.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable("supply_chain.silver.orders_quarantine")
)

print("Valid orders saved:",
      spark.table("supply_chain.silver.orders").count())

print("Quarantined orders saved:",
      spark.table("supply_chain.silver.orders_quarantine").count())

# COMMAND ----------

spark.sql("""
SELECT
    rejection_reason,
    COUNT(*) AS rejected_records
FROM supply_chain.silver.orders_quarantine
GROUP BY rejection_reason
""").show(truncate=False)

# COMMAND ----------

shipments_raw = spark.table(
    "supply_chain.bronze.shipments"
)

shipments_clean = (
    shipments_raw
    .withColumn("shipment_id", F.upper(F.trim("shipment_id")))
    .withColumn("order_id", F.upper(F.trim("order_id")))
    .withColumn(
        "expected_delivery_date",
        F.expr("try_cast(expected_delivery_date AS DATE)")
    )
    .withColumn(
        "actual_delivery_date",
        F.expr("try_cast(actual_delivery_date AS DATE)")
    )
    .withColumn("carrier", F.trim("carrier"))
    .dropDuplicates(["shipment_id"])
)

# Retrieve validated orders

valid_order_keys = (
    spark.table("supply_chain.silver.orders")
    .select("order_id", "order_date")
)

# Validate order references and dates

shipments_validated = (
    shipments_clean
    .join(valid_order_keys, on="order_id", how="left")
    .withColumn(
        "rejection_reason",
        F.when(
            F.col("order_date").isNull(),
            "Invalid or quarantined order reference"
        )
        .when(
            F.col("actual_delivery_date").isNull() |
            F.col("expected_delivery_date").isNull(),
            "Invalid delivery date"
        )
        .when(
            F.col("actual_delivery_date") < F.col("order_date"),
            "Delivery before order date"
        )
    )
)

invalid_shipments = shipments_validated.filter(
    F.col("rejection_reason").isNotNull()
)

valid_shipments = (
    shipments_validated
    .filter(F.col("rejection_reason").isNull())
    .drop("rejection_reason")
)

print("Bronze shipments:", shipments_raw.count())
print("Valid shipments:", valid_shipments.count())
print("Quarantined shipments:", invalid_shipments.count())

# COMMAND ----------

shipments_silver = (
    valid_shipments
    .withColumn(
        "delivery_lead_time_days",
        F.datediff("actual_delivery_date", "order_date")
    )
    .withColumn(
        "delay_days",
        F.greatest(
            F.datediff(
                "actual_delivery_date",
                "expected_delivery_date"
            ),
            F.lit(0)
        )
    )
    .withColumn(
        "on_time_delivery",
        F.when(
            F.col("actual_delivery_date") <=
            F.col("expected_delivery_date"),
            True
        ).otherwise(False)
    )
    .withColumn(
        "processed_timestamp",
        F.current_timestamp()
    )
)

display(shipments_silver.limit(10))

# COMMAND ----------

# Save valid shipments

(
    shipments_silver.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable("supply_chain.silver.shipments")
)

# Save rejected shipments

(
    invalid_shipments
    .withColumn("quarantine_timestamp", F.current_timestamp())
    .write
    .format("delta")
    .mode("overwrite")
    .saveAsTable("supply_chain.silver.shipments_quarantine")
)

print("Valid shipments saved:",
      spark.table("supply_chain.silver.shipments").count())

print("Quarantined shipments saved:",
      spark.table("supply_chain.silver.shipments_quarantine").count())

# COMMAND ----------

spark.sql("""
SELECT
    rejection_reason,
    COUNT(*) AS rejected_records
FROM supply_chain.silver.shipments_quarantine
GROUP BY rejection_reason
""").show(truncate=False)

# COMMAND ----------

display(
    spark.table("supply_chain.silver.shipments")
    .select(
        "shipment_id",
        "carrier",
        "delivery_lead_time_days",
        "delay_days",
        "on_time_delivery"
    )
    .limit(10)
)

# COMMAND ----------

inventory_raw = spark.table(
    "supply_chain.bronze.inventory"
)

inventory_clean = (
    inventory_raw
    .withColumn("inventory_id", F.upper(F.trim("inventory_id")))
    .withColumn("product_id", F.upper(F.trim("product_id")))
    .withColumn("warehouse", F.trim("warehouse"))
    .withColumn(
        "stock_quantity",
        F.expr("try_cast(stock_quantity AS INT)")
    )
    .withColumn(
        "reorder_level",
        F.expr("try_cast(reorder_level AS INT)")
    )
    .withColumn(
        "reserved_quantity",
        F.expr("try_cast(reserved_quantity AS INT)")
    )
    .withColumn(
        "last_updated",
        F.expr("try_cast(last_updated AS DATE)")
    )
    .dropDuplicates(["product_id", "warehouse"])
)

# Verify product references

valid_products = (
    spark.table("supply_chain.silver.products")
    .select("product_id")
    .withColumn("valid_product", F.lit(True))
)

inventory_validated = (
    inventory_clean
    .join(valid_products, on="product_id", how="left")
    .withColumn(
        "rejection_reason",
        F.when(
            F.col("valid_product").isNull(),
            "Invalid product reference"
        )
        .when(
            F.col("stock_quantity").isNull() |
            (F.col("stock_quantity") < 0),
            "Invalid stock quantity"
        )
        .when(
            F.col("reserved_quantity").isNull() |
            (F.col("reserved_quantity") < 0),
            "Invalid reserved quantity"
        )
        .when(
            F.col("reorder_level").isNull() |
            (F.col("reorder_level") < 0),
            "Invalid reorder level"
        )
        .when(
            F.col("last_updated").isNull(),
            "Invalid inventory date"
        )
    )
    .drop("valid_product")
)

valid_inventory = inventory_validated.filter(
    F.col("rejection_reason").isNull()
).drop("rejection_reason")

invalid_inventory = inventory_validated.filter(
    F.col("rejection_reason").isNotNull()
)

print("Bronze inventory:", inventory_raw.count())
print("Valid inventory:", valid_inventory.count())
print("Quarantined inventory:", invalid_inventory.count())

# COMMAND ----------

inventory_silver = (
    valid_inventory
    .withColumn(
        "available_stock",
        F.greatest(
            F.col("stock_quantity") -
            F.col("reserved_quantity"),
            F.lit(0)
        )
    )
    .withColumn(
        "unfulfilled_reserved_quantity",
        F.greatest(
            F.col("reserved_quantity") -
            F.col("stock_quantity"),
            F.lit(0)
        )
    )
    .withColumn(
        "reorder_required",
        F.col("available_stock") < F.col("reorder_level")
    )
    .withColumn(
        "stock_status",
        F.when(
            F.col("available_stock") == 0,
            "Out of Stock"
        )
        .when(
            F.col("reorder_required"),
            "Low Stock"
        )
        .otherwise("In Stock")
    )
    .withColumn(
        "processed_timestamp",
        F.current_timestamp()
    )
)

display(inventory_silver.limit(10))

# COMMAND ----------

# Save valid inventory

(
    inventory_silver.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable("supply_chain.silver.inventory")
)

# Save quarantine table for future invalid records

(
    invalid_inventory.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable("supply_chain.silver.inventory_quarantine")
)

print("Valid inventory saved:",
      spark.table("supply_chain.silver.inventory").count())

print("Quarantined inventory saved:",
      spark.table("supply_chain.silver.inventory_quarantine").count())

# COMMAND ----------

spark.sql("""
SELECT
    stock_status,
    COUNT(*) AS total_records,
    SUM(available_stock) AS total_available_stock
FROM supply_chain.silver.inventory
GROUP BY stock_status
ORDER BY total_records DESC
""").show(truncate=False)

# COMMAND ----------

expected_counts = {
    "suppliers": 50,
    "products": 500,
    "orders": 9950,
    "shipments": 2478,
    "inventory": 2500,
    "orders_quarantine": 50,
    "shipments_quarantine": 16,
    "inventory_quarantine": 0
}

silver_results = []

for table_name, expected_count in expected_counts.items():

    actual_count = spark.table(
        f"supply_chain.silver.{table_name}"
    ).count()

    silver_results.append((
        table_name,
        expected_count,
        actual_count,
        "PASS" if actual_count == expected_count else "FAIL"
    ))

silver_validation_df = spark.createDataFrame(
    silver_results,
    [
        "table_name",
        "expected_count",
        "actual_count",
        "validation_status"
    ]
)

display(silver_validation_df)

assert all(
    row[3] == "PASS" for row in silver_results
), "Silver layer validation failed!"

print("All Silver layer validations passed!")