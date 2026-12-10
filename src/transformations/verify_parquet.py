import pyarrow.parquet as pq
from pathlib import Path

datasets = [
    "advertisers",
    "campaigns",
    "impressions",
    "clicks",
    "conversions"
]

for name in datasets:

    file_path = Path("data/silver") / name / "data.parquet"

    table = pq.read_table(file_path)

    print(f"\n{name.upper()}")
    print("Records:", table.num_rows)
    print("Columns:", table.column_names)
    print("Schema:")
    print(table.schema)