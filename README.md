
# Supply Chain Data Engineering Pipeline

An end-to-end batch data engineering project built using Databricks, PySpark, SQL, Delta Lake, and Unity Catalog to transform raw supply chain data into validated, analytics-ready data products.

## Technology Stack

- Databricks Free Edition and Serverless Compute
- Python, Pandas and PySpark
- Spark SQL
- Delta Lake
- Unity Catalog
- Lakeflow Jobs
- Git and GitHub

## Architecture

The project implements the Medallion Architecture with Bronze, Silver, and Gold layers.

```mermaid
flowchart TD
    A["Synthetic Source Data<br/>CSV and JSON"] --> B["Unity Catalog Volume"]
    B --> C["Bronze Layer<br/>Raw Delta Tables"]
    C --> D["Silver Layer<br/>Cleansing and Validation"]
    D --> E["Gold Layer<br/>Fact and Dimension Tables"]
    D --> F["Quarantine Tables"]
    E --> G["Supplier Performance"]
    E --> H["Inventory Risk Analysis"]
    E --> I["Monthly Procurement Analytics"]
```

## Data Sources

| Dataset | Format | Records |
|---|---|---:|
| Suppliers | CSV | 50 |
| Products | CSV | 500 |
| Purchase Orders | CSV | 10,100 |
| Shipments | JSON | 2,494 |
| Inventory | CSV | 2,500 |
| **Total** | | **15,644** |

The datasets are reproducible synthetic data designed to simulate industrial supply chain operations.

## Pipeline Implementation

### Bronze Layer

- Multi-format CSV and JSON data ingestion
- Explicit source schemas
- Ingestion timestamps and source metadata
- Reusable PySpark ingestion functions
- Managed Delta Lake tables
- Automated record-count validation

### Silver Layer

- Data type conversion and standardization
- Duplicate removal and missing-value detection
- Referential integrity validation
- Data quality rules and quarantine tables
- Shipment delivery feature engineering
- Inventory availability and stock risk calculations

### Gold Layer

- Dimensional data modelling using Star Schema
- Product, supplier, warehouse and date dimensions
- Central order fact table
- Supplier performance KPIs and rankings
- Inventory risk and reorder recommendations
- Monthly procurement trends
- Advanced SQL joins, CTEs and window functions

## Automated Workflow

```mermaid
flowchart LR
    A[Environment Setup] --> B[Generate Source Data]
    B --> C[Bronze Ingestion]
    C --> D[Silver Transformation]
    D --> E[Gold Analytics]
```

The pipeline is orchestrated using a multi-task Databricks Lakeflow Job with sequential task dependencies and automated validation checks.

## Project Results

| Metric | Verified Result |
|---|---:|
| Source records processed | 15,644 |
| Valid Silver records | 15,478 |
| Duplicate records removed | 100 |
| Quarantined records | 66 |
| Bronze Delta tables | 5 |
| Silver Delta tables | 8 |
| Gold Delta tables | 9 |
| Total Delta tables | 22 |
| Order fact records | 9,950 |
| Table count validations | 22/22 passed |
| Observed successful job duration | 2m 49s |

## Business Insights

- Supplier delivery performance and country-wise rankings
- On-time delivery rates and average delivery delays
- Warehouse inventory availability
- Low-stock and out-of-stock identification
- Rule-based reorder quantity recommendations
- Monthly procurement value and month-over-month growth

## Repository Structure

| Notebook | Purpose |
|---|---|
| `01_environment_setup.py` | Catalog and schema configuration |
| `02_generate_source_data.py` | Reproducible synthetic datasets |
| `03_bronze_ingestion.py` | Raw data ingestion into Delta Lake |
| `04_silver_transformation.py` | Data cleansing and validation |
| `05_gold_analytics.py` | Dimensional modelling and business analytics |

## Getting Started

1. Set up a Databricks workspace with Unity Catalog.
2. Import all five notebook source files.
3. Configure serverless compute.
4. Execute the notebooks in numerical order, or configure them as dependent tasks in a Databricks Job.

## Project Scope

This is a hands-on portfolio project using synthetic industrial supply chain data and full-refresh batch processing. Business thresholds and reorder rules are illustrative. No confidential company data is used.

## Author

**Pakiza Naeem**

MS in Computer Science

[LinkedIn](https://www.linkedin.com/in/pakizanaeem)

## License

MIT License
