import pyarrow.parquet as pq
import pandas as pd

# Project datasets
ADVERTISERS_PATH = "data/silver/advertisers/data.parquet"
CAMPAIGNS_PATH = "data/silver/campaigns/data.parquet"
DAILY_PERFORMANCE_PATH = (
    "data/gold/daily_campaign_performance/data.parquet"
)


def extract_parquet(file_path):
    table = pq.read_table(file_path)
    dataframe = table.to_pandas()

    print(f"\nFile: {file_path}")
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