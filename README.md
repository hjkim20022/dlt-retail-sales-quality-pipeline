# Retail sales data quality with Lakeflow

**HeeJung Kim** · Databricks Lakeflow Declarative Pipelines (Delta Live Tables) · PySpark · SQL

An invalid transaction needs an explanation before anyone can correct it. This project keeps the raw CSV records, excludes invalid orders from sales reporting, and gives the sample exceptions a reason in a separate quarantine table.

## Following one order

Order **1012** in the [sample exceptions file](data/sales_bad_records.csv) contains a sofa with a quantity of **−1** and a unit price of **900.00**. The project treats a negative quantity as an exception requiring review. Including this row as a sale would reduce furniture revenue by 900.00.

| Stage | What happens to order 1012 |
|---|---|
| Bronze | Keeps the source record and adds an ingestion timestamp. |
| Silver | The positive-quantity rule excludes the row from clean sales. |
| Quarantine | A separate read of Bronze retains the record with the reason `Invalid quantity`. |
| Gold | Daily and category totals use Silver records. The rejected order contributes no sales. |

![Quarantine table with the reasons recorded for invalid sample rows](images/quarantine_bad_records.png)

[Pipeline code](notebooks/dlt_retail_sales_pipleline.py) · [SQL to trace the order and check the totals](sql/validation_queries.sql)

## Reconcile the sample

The two ordinary sales files contain ten orders. The third file adds five test exceptions covering a missing order ID, a negative quantity, a missing category, a zero price and an invalid date. Loading each file once yields the following expected Gold totals.

| Category | Sales |
|---|---:|
| Electronics | 2,015.00 |
| Furniture | 970.00 |
| Stationery | 32.50 |
| **Total** | **3,017.50** |

The expected daily totals are 2,267.50 for 1 June 2026 and 750.00 for 2 June 2026. Compare the daily and category totals to check that every accepted sale is represented.

## Pipeline evidence

[Successful pipeline run](images/pipeline_success.png) · [Category totals](images/gold_revenue_by_category.png) · [Daily totals](images/gold_daily_sales_summary.png) · [Source CSV files](data)
