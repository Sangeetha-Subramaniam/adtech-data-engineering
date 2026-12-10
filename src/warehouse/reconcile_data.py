import pyarrow.parquet as pq
import os
import pandas as pd
from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL

GOLD_PATH = "data/gold/daily_campaign_performance/data.parquet"

# Read Gold Parquet
gold_df = pq.read_table(GOLD_PATH).to_pandas()

# Calculate aggregate metrics
print("GOLD LAYER SUMMARY")
print("------------------")

print("Total Records:", len(gold_df))
print("Total Impressions:", gold_df["total_impressions"].sum())
print("Total Clicks:", gold_df["total_clicks"].sum())
print("Total Conversions:", gold_df["total_conversions"].sum())
print("Total Revenue:", gold_df["total_revenue"].sum())

# Connect to PostgreSQL
connection_url = URL.create(
    "postgresql+psycopg2",
    username="postgres",
    password=os.environ["DB_PASSWORD"],
    host="localhost",
    port=5432,
    database="adtech_warehouse"
)

engine = create_engine(connection_url)

# Read warehouse data with business keys
query = """
    SELECT
        d.full_date AS impression_date,
        c.campaign_id,
        f.total_impressions,
        f.total_clicks,
        f.total_conversions,
        f.total_revenue,
        f.ctr,
        f.conversion_rate
    FROM fact_campaign_daily f
    JOIN dim_campaign c
        ON f.campaign_key = c.campaign_key
    JOIN dim_date d
        ON f.date_key = d.date_key
"""

with engine.connect() as connection:
    warehouse_df = pd.read_sql(
        text(query), connection
    )

# Normalize date columns
gold_df["impression_date"] = pd.to_datetime(
    gold_df["impression_date"]
).dt.date

warehouse_df["impression_date"] = pd.to_datetime(
    warehouse_df["impression_date"]
).dt.date

# Compare Gold and Warehouse records
comparison_df = gold_df.merge(
    warehouse_df,
    on=["impression_date", "campaign_id"],
    how="outer",
    suffixes=("_gold", "_warehouse"),
    indicator=True,
    validate="one_to_one"
)

print("\nRECORD LEVEL RECONCILIATION")
print("--------------------------")

print("Gold Records:", len(gold_df))
print("Warehouse Records:", len(warehouse_df))
print("Matched Records:", (comparison_df["_merge"] == "both").sum())
print("Missing Records:", (comparison_df["_merge"] != "both").sum())

metrics = [
    "total_impressions",
    "total_clicks",
    "total_conversions",
    "total_revenue",
    "ctr",
    "conversion_rate"
]

print("\nMETRIC LEVEL RECONCILIATION")
print("---------------------------")

for metric in metrics:

    gold_column = f"{metric}_gold"
    warehouse_column = f"{metric}_warehouse"

    comparison_df[gold_column] = pd.to_numeric(
        comparison_df[gold_column]
    )

    comparison_df[warehouse_column] = pd.to_numeric(
        comparison_df[warehouse_column]
    )

    differences = (
        comparison_df[gold_column] -
        comparison_df[warehouse_column]
    ).abs()

    mismatch_count = differences.gt(0.000001).sum()

    print(
        f"{metric}: "
        f"{len(comparison_df) - mismatch_count} matched, "
        f"{mismatch_count} mismatched"
    )