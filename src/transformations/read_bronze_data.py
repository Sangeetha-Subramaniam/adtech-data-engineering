import os
import sys
import shutil
from pathlib import Path

# Ensure Spark workers use the active virtual environment.
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

import pyarrow as pa
import pyarrow.parquet as pq
from pyspark.sql import SparkSession
from pyspark.sql.functions import col
from pyspark.sql.types import (
    StructType, StructField, IntegerType, StringType,
    LongType, TimestampType, DecimalType,
)

from src.data_quality.validate_silver_data import (
    validate_not_null,
    separate_duplicates,
)


# Explicit schemas for Bronze CSV files
SCHEMAS = {
    "Advertisers": StructType([
        StructField("advertiser_id", IntegerType(), False),
        StructField("advertiser_name", StringType(), True),
        StructField("country", StringType(), True),
    ]),
    "Campaigns": StructType([
        StructField("campaign_id", IntegerType(), False),
        StructField("advertiser_id", IntegerType(), False),
        StructField("campaign_name", StringType(), True),
        StructField("budget", LongType(), True),
        StructField("status", StringType(), True),
    ]),
    "Impressions": StructType([
        StructField("impression_id", StringType(), False),
        StructField("campaign_id", IntegerType(), False),
        StructField("user_id", StringType(), False),
        StructField("event_timestamp", TimestampType(), False),
        StructField("device", StringType(), True),
        StructField("country", StringType(), True),
    ]),
    "Clicks": StructType([
        StructField("click_id", StringType(), False),
        StructField("impression_id", StringType(), False),
        StructField("campaign_id", IntegerType(), False),
        StructField("user_id", StringType(), False),
        StructField("event_timestamp", TimestampType(), False),
    ]),
    "Conversions": StructType([
        StructField("conversion_id", StringType(), False),
        StructField("click_id", StringType(), False),
        StructField("campaign_id", IntegerType(), False),
        StructField("user_id", StringType(), False),
        StructField("conversion_timestamp", TimestampType(), False),
        StructField("revenue", DecimalType(12, 2), False),
    ]),
}

# Dataset paths, primary keys, and required columns
DATASET_CONFIG = {
    "Advertisers": {
        "path": "data/bronze/advertisers/advertisers.csv",
        "primary_key": "advertiser_id",
        "required": ["advertiser_id"],
    },
    "Campaigns": {
        "path": "data/bronze/campaigns/campaigns.csv",
        "primary_key": "campaign_id",
        "required": ["campaign_id", "advertiser_id"],
    },
    "Impressions": {
        "path": "data/bronze/impressions/impressions.csv",
        "primary_key": "impression_id",
        "required": [
            "impression_id", "campaign_id", "user_id", "event_timestamp"
        ],
    },
    "Clicks": {
        "path": "data/bronze/clicks/clicks.csv",
        "primary_key": "click_id",
        "required": [
            "click_id", "impression_id", "campaign_id",
            "user_id", "event_timestamp"
        ],
    },
    "Conversions": {
        "path": "data/bronze/conversions/conversions.csv",
        "primary_key": "conversion_id",
        "required": [
            "conversion_id", "click_id", "campaign_id", "user_id",
            "conversion_timestamp", "revenue"
        ],
    },
}

EVENT_TIMESTAMP_COLUMNS = {
    "Impressions": "event_timestamp",
    "Clicks": "event_timestamp",
    "Conversions": "conversion_timestamp",
}


def read_bronze_data(spark, file_path, schema):
    """Read a Bronze CSV using its explicit schema."""
    return spark.read.csv(file_path, header=True, schema=schema)


def validate_foreign_keys(valid_data):
    """Return records with missing parent keys."""
    return {
        "Campaigns": valid_data["Campaigns"].join(
            valid_data["Advertisers"].select("advertiser_id"),
            on="advertiser_id", how="left_anti",
        ),
        "Impressions": valid_data["Impressions"].join(
            valid_data["Campaigns"].select("campaign_id"),
            on="campaign_id", how="left_anti",
        ),
        "Clicks": valid_data["Clicks"].join(
            valid_data["Impressions"].select("impression_id"),
            on="impression_id", how="left_anti",
        ),
        "Conversions": valid_data["Conversions"].join(
            valid_data["Clicks"].select("click_id"),
            on="click_id", how="left_anti",
        ),
    }


def validate_business_rules(valid_data):
    """Return records that violate AdTech business rules."""
    impressions = valid_data["Impressions"]
    clicks = valid_data["Clicks"]
    conversions = valid_data["Conversions"]

    campaign_mismatch = (
        clicks.alias("c")
        .join(
            impressions.alias("i"),
            col("c.impression_id") == col("i.impression_id"),
            "inner",
        )
        .filter(col("c.campaign_id") != col("i.campaign_id"))
        .select("c.*")
    )

    invalid_click_timestamp = (
        clicks.alias("c")
        .join(
            impressions.alias("i"),
            col("c.impression_id") == col("i.impression_id"),
            "inner",
        )
        .filter(col("c.event_timestamp") < col("i.event_timestamp"))
        .select("c.*")
    )

    invalid_revenue = conversions.filter(col("revenue") < 0)

    invalid_conversion_timestamp = (
        conversions.alias("c")
        .join(
            clicks.alias("clk"),
            col("c.click_id") == col("clk.click_id"),
            "inner",
        )
        .filter(
            col("c.conversion_timestamp") < col("clk.event_timestamp")
        )
        .select("c.*")
    )

    return {
        "Clicks": [campaign_mismatch, invalid_click_timestamp],
        "Conversions": [invalid_revenue, invalid_conversion_timestamp],
    }


def build_final_results(
    duplicate_results, null_results, foreign_key_invalid, business_invalid
):
    """Create final Silver and Quarantine DataFrames."""
    final_results = {}

    for name, config in DATASET_CONFIG.items():
        primary_key = config["primary_key"]
        valid_df = null_results[name]["valid"]

        additional_invalid = []
        if name in foreign_key_invalid:
            additional_invalid.append(foreign_key_invalid[name])
        additional_invalid.extend(business_invalid.get(name, []))

        if additional_invalid:
            combined_invalid = additional_invalid[0]
            for invalid_df in additional_invalid[1:]:
                combined_invalid = combined_invalid.unionByName(invalid_df)

            invalid_keys = combined_invalid.select(primary_key).distinct()
            valid_df = valid_df.join(
                invalid_keys, on=primary_key, how="left_anti"
            )
            combined_invalid = combined_invalid.dropDuplicates()
        else:
            combined_invalid = None

        duplicate_df = duplicate_results[name]["duplicates"]
        null_invalid_df = null_results[name]["invalid"]

        if combined_invalid is not None:
            other_invalid_df = (
                null_invalid_df.unionByName(combined_invalid).dropDuplicates()
            )
        else:
            other_invalid_df = null_invalid_df

        final_results[name] = {
            "valid": valid_df,
            "quarantine": duplicate_df.unionByName(other_invalid_df),
        }

    return final_results


def write_parquet_outputs(final_results):
    """Write Silver and Quarantine Parquet outputs.

    Silver event datasets are partitioned by event_date.
    This local implementation uses Spark -> Pandas -> PyArrow.
    """
    for name, results in final_results.items():
        for layer, df in results.items():
            output_layer = "silver" if layer == "valid" else "quarantine"
            output_path = Path("data") / output_layer / name.lower()

            # Clear generated output before rerunning to avoid stale files.
            if output_path.exists():
                shutil.rmtree(output_path)
            output_path.mkdir(parents=True, exist_ok=True)

            pandas_df = df.toPandas()

            if layer == "valid" and name in EVENT_TIMESTAMP_COLUMNS:
                timestamp_column = EVENT_TIMESTAMP_COLUMNS[name]
                pandas_df["event_date"] = pandas_df[timestamp_column].dt.date

                arrow_table = pa.Table.from_pandas(
                    pandas_df, preserve_index=False
                )
                pq.write_to_dataset(
                    arrow_table,
                    root_path=str(output_path),
                    partition_cols=["event_date"],
                )
                print(
                    f"{name} - Silver: {len(pandas_df)} records written "
                    "with event_date partitions"
                )
            else:
                arrow_table = pa.Table.from_pandas(
                    pandas_df, preserve_index=False
                )
                pq.write_table(arrow_table, output_path / "data.parquet")
                print(
                    f"{name} - {layer}: {len(pandas_df)} records written"
                )


def main():
    spark = (
        SparkSession.builder
        .appName("AdTechDataEngineering")
        .master("local[*]")
        .getOrCreate()
    )

    try:
        # 1. Read Bronze datasets.
        bronze_data = {
            name: read_bronze_data(
                spark, config["path"], SCHEMAS[name]
            )
            for name, config in DATASET_CONFIG.items()
        }

        print("\nBronze record counts")
        for name, df in bronze_data.items():
            print(f"{name}: {df.count()}")

        # 2. Detect and separate duplicate primary keys.
        duplicate_results = {}
        print("\nDuplicate validation")
        for name, df in bronze_data.items():
            primary_key = DATASET_CONFIG[name]["primary_key"]
            valid_df, duplicate_df = separate_duplicates(df, primary_key)
            duplicate_results[name] = {
                "valid": valid_df,
                "duplicates": duplicate_df,
            }
            print(
                f"{name}: total={df.count()}, valid={valid_df.count()}, "
                f"duplicate={duplicate_df.count()}"
            )

        # 3. Validate required columns.
        null_results = {}
        print("\nRequired-column / NULL validation")
        for name, results in duplicate_results.items():
            valid_df, invalid_df = validate_not_null(
                results["valid"], DATASET_CONFIG[name]["required"]
            )
            null_results[name] = {
                "valid": valid_df,
                "invalid": invalid_df,
            }
            print(
                f"{name}: valid={valid_df.count()}, "
                f"null-invalid={invalid_df.count()}"
            )

        # Only records passing duplicate and NULL checks go to
        # relationship and business-rule validation.
        valid_data = {
            name: results["valid"] for name, results in null_results.items()
        }

        # 4. Foreign-key validation.
        foreign_key_invalid = validate_foreign_keys(valid_data)
        print("\nForeign-key validation")
        for name, invalid_df in foreign_key_invalid.items():
            print(f"Orphan {name}: {invalid_df.count()}")

        # 5. Business-rule validation.
        business_invalid = validate_business_rules(valid_data)
        print("\nBusiness-rule validation")
        for name, invalid_dfs in business_invalid.items():
            for rule_number, invalid_df in enumerate(invalid_dfs, start=1):
                print(
                    f"{name} rule {rule_number} invalid records: "
                    f"{invalid_df.count()}"
                )

        # 6. Build Silver and Quarantine DataFrames.
        final_results = build_final_results(
            duplicate_results,
            null_results,
            foreign_key_invalid,
            business_invalid,
        )

        print("\nFinal validation results")
        for name, results in final_results.items():
            print(
                f"{name}: Silver={results['valid'].count()}, "
                f"Quarantine={results['quarantine'].count()}"
            )

        # 7. Write Parquet outputs.
        write_parquet_outputs(final_results)

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
