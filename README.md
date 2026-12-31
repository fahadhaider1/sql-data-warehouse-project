# Sales reporting with SQL Server

Why did sales fall when orders grew? In 2012, order volume rose **47.52%** over 2011, but average order value fell **44.02%**. Together, those changes explain a **17.43% decline in sales**. The next question is whether customers bought fewer items or switched to cheaper products.

[Read the sales analysis](SALES_ANALYSIS.md) · [Inspect the SQL](sales_review.sql) · [Check the figures in Python](verify_sales.py)

## What counts as an order?

The CRM sales file has 60,398 lines across 27,659 orders. Counting rows would overstate order volume. The analysis groups lines by order number and excludes 15 orders with invalid dates. Removing just the 19 affected lines would leave 13 orders with incomplete totals.

To reproduce the source figures without SQL Server, run `python3 verify_sales.py` from the repository root. This check does not validate the database joins.

## How the warehouse works

Six CSV files from [CRM](datasets/source_crm) and [ERP](datasets/source_erp) feed three layers. Bronze holds the raw records. Silver standardises fields and corrects sales amounts. Gold joins the sales fact view to customer and product dimensions for reporting.

[Data model](docs/data_model.png) · [Data catalogue](docs/data_catalog.md)

## Run the warehouse in an isolated SQL Server instance

**Warning** — [init_database.sql](scripts/init_database.sql) drops an existing DataWarehouse database. Use a disposable instance with no valuable data.

1. Review and run the initialisation script. Select the DataWarehouse database.
2. Run [Bronze DDL](scripts/bronze/ddl_bronze.SQL). Update the file paths in the [Bronze loader](scripts/bronze/proc_load_bronze.SQL) to locations readable by SQL Server. Run the script, then execute `EXEC bronze.load_bronze;`.
3. Run [Silver DDL](scripts/silver/ddl_silver.sql) and the [Silver loader](scripts/silver/proc_load_silver.sql), then execute `EXEC silver.load_silver;`. Review the [Silver checks](tests/quality_checks_silver.sql).
4. Create the [Gold views](scripts/gold/ddl_gold.sql), inspect the [Gold checks](tests/quality_checks_gold.sql), and run the [sales queries](sales_review.sql). Investigate any discrepancies before reporting totals.
