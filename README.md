# E-Commerce Data Warehouse (PySpark on Databricks)

This project builds a small e-commerce data warehouse on Databricks using PySpark and Unity Catalog, following a medallion (bronze → silver → gold) architecture.

## Architecture

```
CSV files (orders)  ──▶  bronze  ──▶  silver  ──▶  gold
                         raw     transformed   dimensional model
                                  + fact tables
```

* **Bronze** — raw ingested data: `ecommerce_project_catalog.bronze.bronze_table` (append-only, with staging tables per load)
* **Silver** — cleaned & deduplicated data: `ecommerce_project_catalog.sliver.prices_table` and staging tables
* **Gold** — dimensional model and facts: `gold.fact_orders_full_load` (daily grain) and the parent `gold.fact_orders` (monthly aggregates), plus dimension support tables such as `gold.sb_dim_products`

## Notebooks

| Notebook | Purpose |
| --- | --- |
| `setup` | Catalog / schema / table setup |
| `silver_cust_info` | Customer info transformations (silver) |
| `date_table_creation` | Date dimension creation |
| `dim_customer teansformation` | Customer dimension transformation |
| `dim products transformation` | Product dimension transformation |
| `dim prices transformation` | Price / gross-price transformation |
| `fact table full load` | One-shot pipeline: bronze → silver → gold, full history (Delta `MERGE` at each step) |
| `fact table incremental load` | Daily incremental load: new order CSVs from a UC volume → bronze append → silver MERGE → daily gold MERGE → re-aggregate affected months into the parent fact table, then clean up staging tables |

## Fact table design

* **Daily fact** — `gold.fact_orders_full_load`: grain = (date, product_code, customer_code) with `sold_quantity`
* **Monthly parent fact** — `gold.fact_orders`: affected months are re-aggregated from the daily fact and merged in (Delta `MERGE` on date + product_code + customer_code, additive only)
* Deduplication keys in silver: order placement date + order id + product code + customer id

## How to run

1. Requires a Databricks workspace with Unity Catalog and an `ecommerce_project_catalog` catalog.
2. Drop the daily orders CSVs (e.g. `orders_2025_12_01.csv` … `orders_2025_12_31.csv`) into the `landing` volume folder.
3. Run `fact table incremental load` — loaded files are moved to its `processed/` subfolder, and staging tables are dropped automatically at the end.
4. For a full rebuild from history, use `fact table full load`.

## Notes

* Ingestion runs on serverless compute; files land in Unity Catalog volumes and tables.
* The silver schema is intentionally named `sliver`.
* All merges are idempotent — re-running a day does not duplicate rows.
