
import pyarrow.dataset as ds
import pandas as pd

# Project datasets
ADVERTISERS_PATH = "data/silver/advertisers"
CAMPAIGNS_PATH = "data/silver/campaigns"
DAILY_PERFORMANCE_PATH = (
    "data/gold/daily_campaign_performance"
)


def extract_parquet(folder_path):
    dataset = ds.dataset(
        folder_path,
        format="parquet",
        partitioning="hive"
    )

    table = dataset.to_table()
    dataframe = table.to_pandas()

    print(f"\nPath: {folder_path}")
    print(f"Records: {len(dataframe)}")
    print(f"Columns: {list(dataframe.columns)}")

    return dataframe


if __name__ == "__main__":

    advertisers_df = extract_parquet(ADVERTISERS_PATH)
    campaigns_df = extract_parquet(CAMPAIGNS_PATH)
    daily_performance_df = extract_parquet(
        DAILY_PERFORMANCE_PATH
    )

    print("\nAll datasets extracted successfully!")
