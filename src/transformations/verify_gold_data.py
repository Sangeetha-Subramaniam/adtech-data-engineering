import pyarrow.parquet as pq

gold_datasets = {
    "Campaign Performance": "data/gold/campaign_performance/data.parquet",
    "Daily Campaign Performance": "data/gold/daily_campaign_performance/data.parquet",
    "Advertiser Performance": "data/gold/advertiser_performance/data.parquet"
}

for dataset_name, file_path in gold_datasets.items():

    table = pq.read_table(file_path)
    df = table.to_pandas()

    print("\n" + "=" * 50)
    print(dataset_name)
    print("=" * 50)

    print("Total Records:", len(df))
    print("Columns:", df.columns.tolist())
    print("\nSchema:")
    print(table.schema)

    print("\nSample Records:")
    print(df.head(5))