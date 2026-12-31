# Why did sales fall when orders grew?

In 2012, orders rose **47.52%** but sales fell **17.43%**. The average order was worth **44.02% less**. More orders could not compensate for the smaller baskets.

In 2013, average order value fell again. This time, order volume grew enough to lift sales **179.68%**. A sales total alone would hide the change in purchasing patterns.

| Year | Orders | Sales | Average order | Orders YoY | Sales YoY | Average order YoY |
|---|---:|---:|---:|---:|---:|---:|
| 2011 | 2,216 | 7,075,088 | 3,192.73 | — | — | — |
| 2012 | 3,269 | 5,842,231 | 1,787.16 | +47.52% | −17.43% | −44.02% |
| 2013 | 21,274 | 16,339,745 | 768.06 | +550.78% | +179.68% | −57.02% |

**Decision to investigate:** Compare product mix and units per order before recommending a pricing change. A shift toward cheaper products could lower the average even if individual prices stayed constant. The data here does not establish a cause or show margins.

## How the numbers were checked

- The [source CSV](datasets/source_crm/sales_details.csv) has 60,398 lines and 27,659 distinct orders. Sales total 29,356,250 after applying the Silver sales rule. Values use the source units.
- 19 lines lack a usable order date. Removing only those lines would leave parts of 13 baskets in the analysis. Excluding the affected orders removes 15 orders, 39 lines and 10,125 in sales across the full file.
- The comparison covers 2011–2013. Each year has all 12 months represented. The partial years 2010 and 2014 are outside the comparison. A month with records can still be incomplete.
- Average order value = total sales divided by distinct orders. Year-over-year changes use unrounded values.

## Reproduce the analysis

From the repository root, run this command with Python 3.9 or later. No packages or database credentials are required.

```sh
python verify_sales.py
```

The [verification script](verify_sales.py) reads the CSV and runs queries 2–4 from [sales_review.sql](sales_review.sql) in an in-memory SQLite database with YEAR and MONTH functions. It checks the results against the table above and returns a nonzero exit code on a mismatch.

**SQL Server:** Run the same read-only SQL file against an existing project database. Query 1 compares Silver and Gold totals to catch discrepancies after joins. That comparison requires the real warehouse and is outside the Python check. Investigate differences before relying on the Gold figures.

**Setup caution:** The original database initialisation script drops an existing DataWarehouse database. Use an isolated sandbox. The Python verification does not run that script.
