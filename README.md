# ShopVista | Azure Databricks E-commerce Pipeline

![Azure](https://img.shields.io/badge/Azure-0078D4?style=flat-square)
![ADLS Gen2](https://img.shields.io/badge/ADLS%20Gen2-0078D4?style=flat-square)
![Databricks](https://img.shields.io/badge/Databricks-FF3621?style=flat-square&logo=databricks&logoColor=white)
![Apache Spark](https://img.shields.io/badge/Apache%20Spark-E25A1C?style=flat-square&logo=apachespark&logoColor=white)
![PySpark](https://img.shields.io/badge/PySpark-FFD343?style=flat-square&logo=python&logoColor=black)
![Delta Lake](https://img.shields.io/badge/Delta%20Lake-00ADD8?style=flat-square)
![Unity Catalog](https://img.shields.io/badge/Unity%20Catalog-333333?style=flat-square&logo=databricks&logoColor=white)

ShopVista is an e-commerce data engineering project that takes raw CSVs from Azure Data Lake Storage Gen2 (ADLS Gen2) and turns them into analytics-ready Delta tables. I built separate workflows for order-item transactions and reference data, then added a daily sales summary grouped by date and currency.

## Results

| Evidence | Result |
| --- | --- |
| Gold order-item fact table | **1,188,115 rows** in `gld_fact_order_items` |
| Databricks Jobs | A **manually launched** refresh succeeded in **3m 51s**, with both fact and dimension tasks successful |
| Daily sales summary | Quantity, gross sales, discounts, tax, and net sales grouped by date and currency |


## Architecture

![ShopVista Azure pipeline architecture](docs/project_architecture.png)

The diagram shows the broader design. The implementation documented here ends at the analytics-ready Gold tables and does not include a Power BI dashboard.

<details>
<summary>View the implemented data flow</summary>

```mermaid
flowchart LR
    ADLS[ADLS Gen2 CSV landing] --> A[Auto Loader: order items]
    ADLS --> B[Batch reads: five reference datasets]
    A --> BF[Bronze order items]
    B --> BD[Bronze reference tables]
    BF --> SF[Silver cleaned order items]
    BD --> SD[Silver cleaned reference tables]
    SF -->|Delta Change Data Feed| GF[Gold order-item fact]
    SD --> GD[Gold product, customer and date dimensions]
    GF --> SUM[Daily sales by date and currency]
```

</details>

- **Bronze:** Auto Loader uses a checkpoint to track order-item CSVs. Batch notebooks load brands, categories, products, customers, and calendar data.
- **Silver:** PySpark standardizes formats and deduplicates order-item rows using `order_id` and `item_seq`.
- **Gold:** The order-item fact consumes Silver changes and upserts by transaction ID and item sequence. Gold also includes product, customer, and date dimensions.
- **Orchestration:** Databricks Jobs runs the fact and dimension refreshes.

## Repository layout

```text
README.md
notebooks/
  setup/                         # Catalog and external raw volume setup
  medallion_processing_dim/      # dim_bronze, dim_silver, dim_gold
  medallion_processing_fact/     # fact_bronze, fact_silver, fact_gold, daily_summary
docs/
  architecture.png
  evidence/                     # Gold row count and successful refresh screenshots
```
## Current scope

The daily summary refreshes a rolling window relative to the latest transaction date. Older corrections may require a backfill. Returns, shipments, and a Power BI dashboard are not part of the implementation documented here.
