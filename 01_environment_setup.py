# Databricks notebook source
from pyspark.sql import SparkSession

print("Spark version:", spark.version)

print("PySpark environment is ready!")

# COMMAND ----------

spark.sql("SHOW CATALOGS").show(truncate=False)

# COMMAND ----------

spark.sql("CREATE CATALOG IF NOT EXISTS supply_chain")

spark.sql("SHOW CATALOGS").show(truncate=False)

# COMMAND ----------

# Create Medallion Architecture schemas

spark.sql("CREATE SCHEMA IF NOT EXISTS supply_chain.bronze")

spark.sql("CREATE SCHEMA IF NOT EXISTS supply_chain.silver")

spark.sql("CREATE SCHEMA IF NOT EXISTS supply_chain.gold")

# Verify schemas

spark.sql("SHOW SCHEMAS IN supply_chain").show(truncate=False)