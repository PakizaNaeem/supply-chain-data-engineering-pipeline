# Databricks notebook source
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType
)

BASE_PATH = "/Volumes/supply_chain/bronze/source_files"

CATALOG = "supply_chain"
BRONZE_SCHEMA = "bronze"

print("Bronze ingestion environment ready!")

# COMMAND ----------

# Define explicit source schema

suppliers_schema = StructType([
    StructField("supplier_id", StringType(), True),
    StructField("supplier_name", StringType(), True),
    StructField("country", StringType(), True),
    StructField("lead_time_days", StringType(), True),
    StructField("supplier_rating", StringType(), True)
])

# Read CSV using PySpark

suppliers_bronze = (
    spark.read
    .option("header", True)
    .schema(suppliers_schema)
    .csv(f"{BASE_PATH}/suppliers.csv")
)

# Add ingestion metadata

suppliers_bronze = (
    suppliers_bronze
    .withColumn("ingestion_timestamp", F.current_timestamp())
    .withColumn("source_file", F.lit("suppliers.csv"))
)

# Save as a managed Delta Lake table

(
    suppliers_bronze.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable("supply_chain.bronze.suppliers")
)

print(
    "Bronze supplier records:",
    spark.table("supply_chain.bronze.suppliers").count()
)

display(spark.table("supply_chain.bronze.suppliers"))

# COMMAND ----------

def ingest_csv_to_bronze(file_name, table_name, columns):

    schema = StructType([
        StructField(column, StringType(), True)
        for column in columns
    ])

    df = (
        spark.read
        .option("header", True)
        .schema(schema)
        .csv(f"{BASE_PATH}/{file_name}")
    )

    df = (
        df.withColumn(
            "ingestion_timestamp",
            F.current_timestamp()
        )
        .withColumn("source_file", F.lit(file_name))
    )

    full_table_name = f"{CATALOG}.{BRONZE_SCHEMA}.{table_name}"

    (
        df.write
        .format("delta")
        .mode("overwrite")
        .saveAsTable(full_table_name)
    )

    print(
        f"{full_table_name}: "
        f"{spark.table(full_table_name).count()} records"
    )

# COMMAND ----------

# Products ingestion

ingest_csv_to_bronze(
    "products.csv",
    "products",
    [
        "product_id",
        "product_name",
        "category",
        "supplier_id",
        "unit_price",
        "currency",
        "weight_kg"
    ]
)

# Orders ingestion

ingest_csv_to_bronze(
    "orders.csv",
    "orders",
    [
        "order_id",
        "product_id",
        "quantity",
        "order_date",
        "order_status",
        "warehouse"
    ]
)

# Inventory ingestion

ingest_csv_to_bronze(
    "inventory.csv",
    "inventory",
    [
        "inventory_id",
        "product_id",
        "warehouse",
        "stock_quantity",
        "reorder_level",
        "reserved_quantity",
        "last_updated"
    ]
)

# COMMAND ----------

# Define JSON schema

shipments_schema = StructType([
    StructField("shipment_id", StringType(), True),
    StructField("order_id", StringType(), True),
    StructField("expected_delivery_date", StringType(), True),
    StructField("actual_delivery_date", StringType(), True),
    StructField("carrier", StringType(), True),
    StructField("shipment_status", StringType(), True)
])

# Read JSON source

shipments_bronze = (
    spark.read
    .schema(shipments_schema)
    .json(f"{BASE_PATH}/shipments.json")
)

# Add ingestion metadata

shipments_bronze = (
    shipments_bronze
    .withColumn("ingestion_timestamp", F.current_timestamp())
    .withColumn("source_file", F.lit("shipments.json"))
)

# Save Delta Lake table

(
    shipments_bronze.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable("supply_chain.bronze.shipments")
)

print(
    "Bronze shipment records:",
    spark.table("supply_chain.bronze.shipments").count()
)

display(spark.table("supply_chain.bronze.shipments").limit(10))

# COMMAND ----------

spark.sql("""
SHOW TABLES IN supply_chain.bronze
""").show(truncate=False)

# COMMAND ----------

expected_counts = {
    "suppliers": 50,
    "products": 500,
    "orders": 10100,
    "shipments": 2494,
    "inventory": 2500
}

validation_results = []

for table_name, expected_count in expected_counts.items():

    full_table_name = f"supply_chain.bronze.{table_name}"

    actual_count = spark.table(full_table_name).count()

    validation_results.append((
        table_name,
        expected_count,
        actual_count,
        "PASS" if actual_count == expected_count else "FAIL"
    ))

validation_df = spark.createDataFrame(
    validation_results,
    [
        "table_name",
        "expected_count",
        "actual_count",
        "validation_status"
    ]
)

display(validation_df)

# Fail the pipeline if any count is incorrect
assert all(
    row[3] == "PASS" for row in validation_results
), "Bronze ingestion validation failed!"

print("All Bronze ingestion validations passed!")

# COMMAND ----------

spark.sql("""
DESCRIBE DETAIL supply_chain.bronze.orders
""").select(
    "format",
    "name",
    "numFiles",
    "sizeInBytes"
).show(truncate=False)