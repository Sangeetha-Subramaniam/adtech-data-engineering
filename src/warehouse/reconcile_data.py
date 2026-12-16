
import os

import pandas as pd
import pyarrow.dataset as ds

from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL


GOLD_PATH = "data/gold/daily_campaign_performance"

METRICS = [
    "total_impressions",
    "total_clicks",
    "total_conversions",
    "total_revenue",
    "ctr",
    "conversion_rate"
]

TOLERANCE = 0.000001


# --------------------------------------------------
# Read Gold Layer
# --------------------------------------------------

def read_gold_data():

    print("\nReading Gold layer...")

    dataset = ds.dataset(
        GOLD_PATH,
        format="parquet"
    )

    gold_df = dataset.to_table().to_pandas()

    if gold_df.empty:
        raise ValueError(
            "Gold dataset is empty. Reconciliation stopped."
        )

    gold_df["impression_date"] = pd.to_datetime(
        gold_df["impression_date"]
    ).dt.date

    print("Gold records:", len(gold_df))

    return gold_df


# --------------------------------------------------
# Read PostgreSQL Warehouse
# --------------------------------------------------

def read_warehouse_data():

    print("\nConnecting to PostgreSQL warehouse...")

    connection_url = URL.create(
        "postgresql+psycopg2",
        username=os.environ["DB_USER"],
        password=os.environ["DB_PASSWORD"],
        host=os.environ["DB_HOST"],
        port=int(os.environ["DB_PORT"]),
        database=os.environ["DB_NAME"]
    )

    engine = create_engine(connection_url)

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

    try:

        with engine.connect() as connection:

            warehouse_df = pd.read_sql(
                text(query),
                connection
            )

    finally:
        engine.dispose()

    if warehouse_df.empty:
        raise ValueError(
            "Warehouse dataset is empty. Reconciliation stopped."
        )

    warehouse_df["impression_date"] = pd.to_datetime(
        warehouse_df["impression_date"]
    ).dt.date

    print("Warehouse records:", len(warehouse_df))

    return warehouse_df


# --------------------------------------------------
# Print Layer Summary
# --------------------------------------------------

def print_layer_summary(gold_df, warehouse_df):

    print("\nGOLD LAYER SUMMARY")
    print("------------------")

    print("Total Records:", len(gold_df))
    print(
        "Total Impressions:",
        gold_df["total_impressions"].sum()
    )
    print(
        "Total Clicks:",
        gold_df["total_clicks"].sum()
    )
    print(
        "Total Conversions:",
        gold_df["total_conversions"].sum()
    )
    print(
        "Total Revenue:",
        gold_df["total_revenue"].sum()
    )

    print("\nDATE RANGE")
    print("----------")

    print(
        "Gold:",
        gold_df["impression_date"].min(),
        "to",
        gold_df["impression_date"].max()
    )

    print(
        "Warehouse:",
        warehouse_df["impression_date"].min(),
        "to",
        warehouse_df["impression_date"].max()
    )


# --------------------------------------------------
# Record Level Reconciliation
# --------------------------------------------------

def reconcile_records(gold_df, warehouse_df):

    comparison_df = gold_df.merge(
        warehouse_df,
        on=["impression_date", "campaign_id"],
        how="outer",
        suffixes=("_gold", "_warehouse"),
        indicator=True,
        validate="one_to_one"
    )

    matched_df = comparison_df[
        comparison_df["_merge"] == "both"
    ].copy()

    gold_only_df = comparison_df[
        comparison_df["_merge"] == "left_only"
    ]

    warehouse_only_df = comparison_df[
        comparison_df["_merge"] == "right_only"
    ]

    print("\nRECORD LEVEL RECONCILIATION")
    print("--------------------------")

    print("Gold Records:", len(gold_df))
    print("Warehouse Records:", len(warehouse_df))
    print("Matched Records:", len(matched_df))
    print("Gold-only Records:", len(gold_only_df))
    print("Warehouse-only Records:", len(warehouse_only_df))

    print("\nGOLD-ONLY SAMPLE")
    print("----------------")

    if not gold_only_df.empty:

        print(
            gold_only_df[
                ["impression_date", "campaign_id"]
            ].head(15).to_string(index=False)
        )

    else:
        print("No Gold-only records.")

    print("\nWAREHOUSE-ONLY SAMPLE")
    print("---------------------")

    if not warehouse_only_df.empty:

        print(
            warehouse_only_df[
                ["impression_date", "campaign_id"]
            ].head(15).to_string(index=False)
        )

    else:
        print("No warehouse-only records.")

    return comparison_df, matched_df


# --------------------------------------------------
# Metric Level Reconciliation
# --------------------------------------------------

def reconcile_metrics(matched_df):

    print("\nMETRIC LEVEL RECONCILIATION")
    print("---------------------------")

    mismatch_mask = pd.Series(
        False,
        index=matched_df.index
    )

    for metric in METRICS:

        gold_values = pd.to_numeric(
            matched_df[f"{metric}_gold"],
            errors="coerce"
        )

        warehouse_values = pd.to_numeric(
            matched_df[f"{metric}_warehouse"],
            errors="coerce"
        )

        differences = (
            gold_values - warehouse_values
        ).abs()

        metric_mismatch = (
            differences.isna()
            | differences.gt(TOLERANCE)
        )

        mismatch_mask |= metric_mismatch

        mismatch_count = int(
            metric_mismatch.sum()
        )

        print(
            f"{metric}: "
            f"{len(matched_df) - mismatch_count} matched, "
            f"{mismatch_count} mismatched"
        )

    actual_mismatches = matched_df[
        mismatch_mask
    ].copy()

    print("\nACTUAL MISMATCHED RECORDS")
    print("-------------------------")

    print(
        "Records with at least one metric mismatch:",
        len(actual_mismatches)
    )

    if not actual_mismatches.empty:

        sample_columns = [
            "impression_date",
            "campaign_id"
        ]

        for metric in METRICS:

            sample_columns.extend([
                f"{metric}_gold",
                f"{metric}_warehouse"
            ])

        print(
            actual_mismatches[
                sample_columns
            ].head(15).to_string(index=False)
        )

    else:

        print(
            "All matched records have identical metrics."
        )

    return actual_mismatches


# --------------------------------------------------
# Main Reconciliation Pipeline
# --------------------------------------------------

def main():

    # 1. Read Gold and Warehouse data
    gold_df = read_gold_data()

    warehouse_df = read_warehouse_data()

    # 2. Print layer summary
    print_layer_summary(
        gold_df,
        warehouse_df
    )

    # 3. Compare records
    comparison_df, matched_df = reconcile_records(
        gold_df,
        warehouse_df
    )

    # 4. Compare metrics
    actual_mismatches = reconcile_metrics(
        matched_df
    )

    # 5. Calculate record differences
    gold_only_count = int(
        (comparison_df["_merge"] == "left_only").sum()
    )

    warehouse_only_count = int(
        (comparison_df["_merge"] == "right_only").sum()
    )

    # 6. Final summary
    print("\nFINAL RECONCILIATION SUMMARY")
    print("----------------------------")

    print("Gold records:", len(gold_df))
    print("Warehouse records:", len(warehouse_df))
    print("Matched records:", len(matched_df))
    print("Gold-only records:", gold_only_count)
    print("Warehouse-only records:", warehouse_only_count)
    print("Metric mismatches:", len(actual_mismatches))

    # 7. Reconciliation quality gate
    if (
        gold_only_count > 0
        or warehouse_only_count > 0
        or len(actual_mismatches) > 0
    ):

        print("\nRECONCILIATION FAILED!")

        raise RuntimeError(
            "Gold and Warehouse data do not match."
        )

    print("\nRECONCILIATION PASSED!")
    print(
        "Gold and Warehouse data match completely."
    )


# --------------------------------------------------
# Entry Point
# --------------------------------------------------

if __name__ == "__main__":

    main()
