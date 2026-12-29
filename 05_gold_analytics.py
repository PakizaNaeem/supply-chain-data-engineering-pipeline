# Databricks notebook source
from pyspark.sql import functions as F

CATALOG = "supply_chain"
SILVER_SCHEMA = "silver"
GOLD_SCHEMA = "gold"

print("Gold analytics environment ready!")

# COMMAND ----------

spark.sql("""
CREATE OR REPLACE TABLE supply_chain.gold.dim_product
USING DELTA AS

SELECT
    product_id,
    product_name,
    category,
    supplier_id,
    unit_price,
    currency,
    weight_kg
FROM supply_chain.silver.products
""")

print(
    "Product dimension records:",
    spark.table("supply_chain.gold.dim_product").count()
)

# COMMAND ----------

spark.sql("""
CREATE OR REPLACE TABLE supply_chain.gold.dim_supplier
USING DELTA AS

SELECT
    supplier_id,
    supplier_name,
    country,
    lead_time_days,
    supplier_rating
FROM supply_chain.silver.suppliers
""")

print(
    "Supplier dimension records:",
    spark.table("supply_chain.gold.dim_supplier").count()
)

# COMMAND ----------

spark.sql("""
CREATE OR REPLACE TABLE supply_chain.gold.dim_warehouse
USING DELTA AS

SELECT DISTINCT warehouse
FROM supply_chain.silver.inventory
""")

display(
    spark.table("supply_chain.gold.dim_warehouse")
)

# COMMAND ----------

spark.sql("""
CREATE OR REPLACE TABLE supply_chain.gold.dim_date
USING DELTA AS

SELECT
    CAST(DATE_FORMAT(calendar_date, 'yyyyMMdd') AS INT) AS date_key,
    calendar_date,
    YEAR(calendar_date) AS year,
    MONTH(calendar_date) AS month,
    DATE_FORMAT(calendar_date, 'MMMM') AS month_name,
    QUARTER(calendar_date) AS quarter,
    DAYOFMONTH(calendar_date) AS day_of_month,
    DAYOFWEEK(calendar_date) AS day_of_week,
    DATE_FORMAT(calendar_date, 'EEEE') AS day_name
FROM (
    SELECT EXPLODE(
        SEQUENCE(
            DATE('2026-01-01'),
            DATE('2026-12-31'),
            INTERVAL 1 DAY
        )
    ) AS calendar_date
)
""")

print(
    "Date dimension records:",
    spark.table("supply_chain.gold.dim_date").count()
)

display(spark.table("supply_chain.gold.dim_date").limit(10))

# COMMAND ----------

spark.sql("""
CREATE OR REPLACE TABLE supply_chain.gold.fact_orders
USING DELTA AS

SELECT
    o.order_id,
    o.product_id,
    p.supplier_id,
    o.warehouse,
    d.date_key,
    o.order_date,
    o.quantity,
    p.unit_price,
    p.currency,

    CAST(
        o.quantity * p.unit_price
        AS DECIMAL(18, 2)
    ) AS order_value,

    o.order_status,
    sh.shipment_id,
    sh.carrier,
    sh.delivery_lead_time_days,
    sh.delay_days,
    sh.on_time_delivery

FROM supply_chain.silver.orders o

INNER JOIN supply_chain.gold.dim_product p
    ON o.product_id = p.product_id

INNER JOIN supply_chain.gold.dim_supplier s
    ON p.supplier_id = s.supplier_id

INNER JOIN supply_chain.gold.dim_date d
    ON o.order_date = d.calendar_date

INNER JOIN supply_chain.gold.dim_warehouse w
    ON o.warehouse = w.warehouse

LEFT JOIN supply_chain.silver.shipments sh
    ON o.order_id = sh.order_id
""")

print(
    "Fact orders records:",
    spark.table("supply_chain.gold.fact_orders").count()
)

display(
    spark.table("supply_chain.gold.fact_orders").limit(10)
)

# COMMAND ----------

spark.sql("""
SELECT
    COUNT(*) AS total_records,
    COUNT(DISTINCT order_id) AS unique_orders,
    COUNT(shipment_id) AS linked_shipments
FROM supply_chain.gold.fact_orders
""").show(truncate=False)

# COMMAND ----------

spark.sql("""
CREATE OR REPLACE TABLE
    supply_chain.gold.supplier_performance
USING DELTA AS

SELECT
    s.supplier_id,
    s.supplier_name,
    s.country,
    s.supplier_rating,

    COUNT(f.order_id) AS total_orders,

    SUM(
        CASE WHEN f.order_status = 'Completed'
        THEN f.order_value ELSE 0 END
    ) AS completed_order_value_sek,

    COUNT(f.shipment_id) AS total_deliveries,

    SUM(
        CASE WHEN f.on_time_delivery = TRUE
        THEN 1 ELSE 0 END
    ) AS on_time_deliveries,

    ROUND(
        100.0 * SUM(
            CASE WHEN f.on_time_delivery = TRUE
            THEN 1 ELSE 0 END
        ) / NULLIF(COUNT(f.shipment_id), 0),
        2
    ) AS on_time_delivery_rate,

    ROUND(AVG(f.delivery_lead_time_days), 2)
        AS avg_lead_time_days,

    ROUND(AVG(f.delay_days), 2)
        AS avg_delay_days

FROM supply_chain.gold.dim_supplier s

LEFT JOIN supply_chain.gold.fact_orders f
    ON s.supplier_id = f.supplier_id

GROUP BY
    s.supplier_id,
    s.supplier_name,
    s.country,
    s.supplier_rating
""")

display(
    spark.table("supply_chain.gold.supplier_performance")
    .orderBy(F.desc_nulls_last("on_time_delivery_rate"))
    .limit(10)
)

# COMMAND ----------

spark.sql("""
CREATE OR REPLACE TABLE
    supply_chain.gold.supplier_rankings
USING DELTA AS

SELECT
    supplier_id,
    supplier_name,
    country,
    supplier_rating,
    total_orders,
    total_deliveries,
    on_time_delivery_rate,
    avg_lead_time_days,
    avg_delay_days,

    DENSE_RANK() OVER (
        ORDER BY on_time_delivery_rate DESC NULLS LAST
    ) AS global_rank,

    DENSE_RANK() OVER (
        PARTITION BY country
        ORDER BY on_time_delivery_rate DESC NULLS LAST
    ) AS country_rank,

    ROUND(
        AVG(on_time_delivery_rate) OVER (
            PARTITION BY country
        ), 2
    ) AS country_avg_delivery_rate,

    CASE
        WHEN on_time_delivery_rate IS NULL THEN 'No Data'
        WHEN on_time_delivery_rate >= 90 THEN 'Excellent'
        WHEN on_time_delivery_rate >= 75 THEN 'Good'
        WHEN on_time_delivery_rate >= 50 THEN 'Needs Improvement'
        ELSE 'High Risk'
    END AS performance_category

FROM supply_chain.gold.supplier_performance
""")

display(
    spark.table("supply_chain.gold.supplier_rankings")
    .orderBy("global_rank")
    .limit(10)
)

# COMMAND ----------

spark.sql("""
SELECT
    performance_category,
    COUNT(*) AS supplier_count,
    ROUND(AVG(on_time_delivery_rate), 2)
        AS avg_delivery_rate
FROM supply_chain.gold.supplier_rankings
GROUP BY performance_category
ORDER BY supplier_count DESC
""").show(truncate=False)

# COMMAND ----------

spark.sql("""
CREATE OR REPLACE TABLE
    supply_chain.gold.inventory_risk_analysis
USING DELTA AS

SELECT
    i.inventory_id,
    i.product_id,
    p.product_name,
    p.category,
    p.supplier_id,
    i.warehouse,
    i.stock_quantity,
    i.reserved_quantity,
    i.available_stock,
    i.unfulfilled_reserved_quantity,
    i.reorder_level,
    i.stock_status,
    i.reorder_required,
    p.unit_price,

    CAST(
        i.stock_quantity * p.unit_price
        AS DECIMAL(18, 2)
    ) AS inventory_value_sek,

    GREATEST(
        i.reorder_level + i.reserved_quantity - i.stock_quantity,
        0
    ) AS suggested_reorder_quantity,

    CASE
        WHEN i.available_stock = 0 THEN 'Critical'
        WHEN i.available_stock < i.reorder_level
            THEN 'Warning'
        ELSE 'Normal'
    END AS risk_level

FROM supply_chain.silver.inventory i

INNER JOIN supply_chain.gold.dim_product p
    ON i.product_id = p.product_id
""")

display(
    spark.table("supply_chain.gold.inventory_risk_analysis")
    .filter(F.col("reorder_required") == True)
    .limit(10)
)

# COMMAND ----------

spark.sql("""
SELECT
    warehouse,
    COUNT(*) AS total_product_records,

    SUM(
        CASE WHEN risk_level = 'Critical'
        THEN 1 ELSE 0 END
    ) AS critical_products,

    SUM(
        CASE WHEN risk_level = 'Warning'
        THEN 1 ELSE 0 END
    ) AS low_stock_products,

    SUM(inventory_value_sek)
        AS total_inventory_value_sek,

    SUM(suggested_reorder_quantity)
        AS suggested_reorder_units

FROM supply_chain.gold.inventory_risk_analysis

GROUP BY warehouse
ORDER BY critical_products DESC
""").show(truncate=False)

# COMMAND ----------

spark.sql("""
CREATE OR REPLACE TABLE
    supply_chain.gold.monthly_procurement
USING DELTA AS

WITH monthly_summary AS (

    SELECT
        d.year,
        d.month,
        d.month_name,

        COUNT(f.order_id) AS total_orders,

        SUM(
            CASE WHEN f.order_status = 'Completed'
            THEN f.quantity ELSE 0 END
        ) AS completed_units,

        SUM(
            CASE WHEN f.order_status = 'Completed'
            THEN f.order_value ELSE 0 END
        ) AS completed_order_value_sek

    FROM supply_chain.gold.fact_orders f

    INNER JOIN supply_chain.gold.dim_date d
        ON f.date_key = d.date_key

    GROUP BY
        d.year,
        d.month,
        d.month_name
),

monthly_comparison AS (

    SELECT *,
        LAG(completed_order_value_sek) OVER (
            ORDER BY year, month
        ) AS previous_month_value

    FROM monthly_summary
)

SELECT *,
    ROUND(
        100.0 *
        (completed_order_value_sek - previous_month_value)
        / NULLIF(previous_month_value, 0),
        2
    ) AS month_over_month_growth

FROM monthly_comparison
""")

display(
    spark.table("supply_chain.gold.monthly_procurement")
    .orderBy("year", "month")
)

# COMMAND ----------

expected_gold_counts = {
    "dim_product": 500,
    "dim_supplier": 50,
    "dim_warehouse": 5,
    "dim_date": 365,
    "fact_orders": 9950,
    "supplier_performance": 50,
    "supplier_rankings": 50,
    "inventory_risk_analysis": 2500,
    "monthly_procurement": 11
}

gold_results = []

for table_name, expected_count in expected_gold_counts.items():

    actual_count = spark.table(
        f"supply_chain.gold.{table_name}"
    ).count()

    gold_results.append((
        table_name,
        expected_count,
        actual_count,
        "PASS" if actual_count == expected_count else "FAIL"
    ))

gold_validation_df = spark.createDataFrame(
    gold_results,
    [
        "table_name",
        "expected_count",
        "actual_count",
        "validation_status"
    ]
)

display(gold_validation_df)

assert all(
    row[3] == "PASS" for row in gold_results
), "Gold layer validation failed!"

print("All Gold layer validations passed!")

# COMMAND ----------

fact_count = spark.table(
    "supply_chain.gold.fact_orders"
).count()

monthly_count = spark.sql("""
SELECT SUM(total_orders) AS total
FROM supply_chain.gold.monthly_procurement
""").first()["total"]

supplier_count = spark.sql("""
SELECT SUM(total_orders) AS total
FROM supply_chain.gold.supplier_performance
""").first()["total"]

print("Fact orders:", fact_count)
print("Monthly aggregated orders:", monthly_count)
print("Supplier aggregated orders:", supplier_count)

assert fact_count == monthly_count == supplier_count, \
    "Business data reconciliation failed!"

print("Business reconciliation passed!")