"""Reproduce the sales review from the repository CSV using Python 3.9+.

This is a source-level cross-check. It cannot test actual SQL Server joins.
"""
import csv
import sqlite3
from datetime import datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parent


def parse_date(value):
    if len(value) != 8:
        return None
    return datetime.strptime(value, "%Y%m%d").date().isoformat()


def clean(row):
    # Mirror the sales rule in scripts/silver/proc_load_silver.sql.
    raw = int(row["sls_sales"]) if row["sls_sales"] else None
    price = int(row["sls_price"]) if row["sls_price"] else None
    amount = raw
    if price is not None:
        expected = int(row["sls_quantity"]) * abs(price)
        if raw is None or raw <= 0 or raw != expected:
            amount = expected
    if amount is None or amount <= 0:
        raise ValueError("Unresolved sale on " + row["sls_ord_num"])
    return row["sls_ord_num"], parse_date(row["sls_order_dt"]), amount


def main():
    db = sqlite3.connect(":memory:")
    for name, offset, end in [("YEAR", 0, 4), ("MONTH", 5, 7)]:
        db.create_function(name, 1, lambda s, i=offset, j=end: int(s[i:j]) if s else None)
    db.execute("ATTACH DATABASE ':memory:' AS gold")
    db.execute("CREATE TABLE gold.fact_sales(order_number TEXT, order_date TEXT, sales_amount INTEGER)")
    with (ROOT / "datasets/source_crm/sales_details.csv").open(encoding="utf-8-sig", newline="") as f:
        db.executemany("INSERT INTO gold.fact_sales VALUES (?,?,?)", map(clean, csv.DictReader(f)))
    totals = db.execute(
        "SELECT COUNT(*), COUNT(DISTINCT order_number), SUM(sales_amount) FROM gold.fact_sales"
    ).fetchone()
    print("Lines, orders, sales:", totals)
    # Skip query 1: it needs the real Silver tables and Gold joins.
    queries = (ROOT / "sales_review.sql").read_text(encoding="utf-8").split(";", 1)[1]
    results = []
    for statement in queries.split(";"):
        if statement.strip():
            cur = db.execute(statement)
            print(" | ".join(col[0] for col in cur.description))
            rows = cur.fetchall()
            results.append(rows)
            for row in rows[:5]:
                print(*row, sep=" | ")
            print("Rows:", len(rows))


    expected = [
        [(19, 4992)],
        [(2011, 2216, 7075088, 3192.73, None, None, None),
         (2012, 3269, 5842231, 1787.16, -17.43, 47.52, -44.02),
         (2013, 21274, 16339745, 768.06, 179.68, 550.78, -57.02)],
        [(15, 39, 10125)],
    ]
    if totals != (60398, 27659, 29356250) or results != expected:
        raise ValueError("Results changed. Review the input data and aggregation rules.")
    print("PASS: source totals, annual metrics and excluded orders match the sample.")


if __name__ == "__main__":
    main()
