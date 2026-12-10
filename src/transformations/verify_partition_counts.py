
import pyarrow.dataset as ds
from pathlib import Path

datasets = ["impressions", "clicks", "conversions"]

expected_counts = {
    "impressions": 100000,
    "clicks": 20000,
    "conversions": 5000
}

for name in datasets:
    folder = Path("data/silver") / name

    dataset = ds.dataset(
        folder,
        format="parquet",
        partitioning="hive"
    )

    actual_count = dataset.count_rows()

    print(f"\n{name.upper()}")
    print("Expected:", expected_counts[name])
    print("Actual:", actual_count)
    print("Match:", actual_count == expected_counts[name])
