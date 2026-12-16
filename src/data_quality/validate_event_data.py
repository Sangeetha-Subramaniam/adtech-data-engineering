
import csv
from pathlib import Path
from datetime import datetime

# Project directories
PROJECT_ROOT = Path(__file__).resolve().parents[2]

RAW_DIR = PROJECT_ROOT / "data" / "raw"
PROCESSED_DIR = PROJECT_ROOT / "data" / "processed"
QUARANTINE_DIR = PROJECT_ROOT / "data" / "quarantine"

PROCESSED_DIR.mkdir(parents=True, exist_ok=True)
QUARANTINE_DIR.mkdir(parents=True, exist_ok=True)


def read_csv(file_path):
    with open(file_path, "r", newline="", encoding="utf-8") as file:
        return list(csv.DictReader(file))


def write_csv(file_path, records):
    if not records:
        return

    with open(file_path, "w", newline="", encoding="utf-8") as file:
        writer = csv.DictWriter(file, fieldnames=records[0].keys())
        writer.writeheader()
        writer.writerows(records)


def validate_unique_and_required(records, id_field, required_fields):
    valid_records = []
    invalid_records = []
    seen_ids = set()

    for record in records:
        record_id = record.get(id_field, "").strip()

        missing_fields = [
            field for field in required_fields
            if not record.get(field, "").strip()
        ]

        if missing_fields or record_id in seen_ids:
            invalid_records.append(record)
            continue

        seen_ids.add(record_id)
        valid_records.append(record)

    return valid_records, invalid_records


def validate_foreign_key(records, foreign_key, valid_ids):
    valid_records = []
    invalid_records = []

    for record in records:
        if record.get(foreign_key) in valid_ids:
            valid_records.append(record)
        else:
            invalid_records.append(record)

    return valid_records, invalid_records


def validate_timestamp(records, timestamp_field, reference_map,
                       reference_id_field, reference_timestamp_field):
    valid_records = []
    invalid_records = []

    for record in records:
        reference_id = record.get(reference_id_field)

        if reference_id not in reference_map:
            invalid_records.append(record)
            continue

        try:
            current_time = datetime.fromisoformat(
                record[timestamp_field]
            )
            reference_time = datetime.fromisoformat(
                reference_map[reference_id][reference_timestamp_field]
            )

            if current_time > reference_time:
                valid_records.append(record)
            else:
                invalid_records.append(record)

        except (ValueError, TypeError, KeyError):
            invalid_records.append(record)

    return valid_records, invalid_records


def process_dataset(name, records, id_field, required_fields):
    valid, invalid = validate_unique_and_required(
        records, id_field, required_fields
    )

    write_csv(PROCESSED_DIR / f"{name}.csv", valid)
    write_csv(QUARANTINE_DIR / f"{name}.csv", invalid)

    return valid, invalid


def main():
    print("Starting Data Quality Validation...\n")

    advertisers = read_csv(RAW_DIR / "advertisers.csv")
    campaigns = read_csv(RAW_DIR / "campaigns.csv")
    impressions = read_csv(RAW_DIR / "impressions.csv")
    clicks = read_csv(RAW_DIR / "clicks.csv")
    conversions = read_csv(RAW_DIR / "conversions.csv")

    report = {}

    # 1. Advertisers
    advertisers_valid, advertisers_invalid = process_dataset(
        "advertisers",
        advertisers,
        "advertiser_id",
        ["advertiser_id", "advertiser_name", "country"]
    )
    report["Advertisers"] = (
        len(advertisers), len(advertisers_valid), len(advertisers_invalid)
    )

    # 2. Campaigns
    campaigns, invalid = validate_unique_and_required(
        campaigns,
        "campaign_id",
        ["campaign_id", "advertiser_id", "campaign_name", "budget", "status"]
    )
    campaigns, fk_invalid = validate_foreign_key(
        campaigns,
        "advertiser_id",
        {r["advertiser_id"] for r in advertisers_valid}
    )
    invalid.extend(fk_invalid)

    campaigns_valid = campaigns
    write_csv(PROCESSED_DIR / "campaigns.csv", campaigns_valid)
    write_csv(QUARANTINE_DIR / "campaigns.csv", invalid)
    report["Campaigns"] = (
        20 if False else len(campaigns_valid) + len(invalid),
        len(campaigns_valid), len(invalid)
    )

    # 3. Impressions
    impressions, invalid = validate_unique_and_required(
        impressions,
        "impression_id",
        ["impression_id", "campaign_id", "user_id", "event_timestamp"]
    )
    impressions, fk_invalid = validate_foreign_key(
        impressions,
        "campaign_id",
        {r["campaign_id"] for r in campaigns_valid}
    )
    invalid.extend(fk_invalid)

    impressions_valid = impressions
    write_csv(PROCESSED_DIR / "impressions.csv", impressions_valid)
    write_csv(QUARANTINE_DIR / "impressions.csv", invalid)
    report["Impressions"] = (
        len(impressions_valid) + len(invalid),
        len(impressions_valid), len(invalid)
    )

    # 4. Clicks
    clicks, invalid = validate_unique_and_required(
        clicks,
        "click_id",
        ["click_id", "impression_id", "campaign_id", "user_id",
         "event_timestamp"]
    )

    clicks, fk_invalid = validate_foreign_key(
        clicks,
        "impression_id",
        {r["impression_id"] for r in impressions_valid}
    )
    invalid.extend(fk_invalid)

    clicks, fk_invalid = validate_foreign_key(
        clicks,
        "campaign_id",
        {r["campaign_id"] for r in campaigns_valid}
    )
    invalid.extend(fk_invalid)

    impression_map = {r["impression_id"]: r for r in impressions_valid}
    clicks, time_invalid = validate_timestamp(
        clicks, "event_timestamp", impression_map,
        "impression_id", "event_timestamp"
    )
    invalid.extend(time_invalid)

    clicks_valid = clicks
    write_csv(PROCESSED_DIR / "clicks.csv", clicks_valid)
    write_csv(QUARANTINE_DIR / "clicks.csv", invalid)
    report["Clicks"] = (
        len(clicks_valid) + len(invalid),
        len(clicks_valid), len(invalid)
    )

    # 5. Conversions
    conversions, invalid = validate_unique_and_required(
        conversions,
        "conversion_id",
        ["conversion_id", "click_id", "campaign_id", "user_id",
         "conversion_timestamp", "revenue"]
    )

    conversions, fk_invalid = validate_foreign_key(
        conversions,
        "click_id",
        {r["click_id"] for r in clicks_valid}
    )
    invalid.extend(fk_invalid)

    conversions, fk_invalid = validate_foreign_key(
        conversions,
        "campaign_id",
        {r["campaign_id"] for r in campaigns_valid}
    )
    invalid.extend(fk_invalid)

    click_map = {r["click_id"]: r for r in clicks_valid}
    conversions, time_invalid = validate_timestamp(
        conversions, "conversion_timestamp", click_map,
        "click_id", "event_timestamp"
    )
    invalid.extend(time_invalid)

    conversions_valid = conversions
    write_csv(PROCESSED_DIR / "conversions.csv", conversions_valid)
    write_csv(QUARANTINE_DIR / "conversions.csv", invalid)
    report["Conversions"] = (
        len(conversions_valid) + len(invalid),
        len(conversions_valid), len(invalid)
    )

    # Final report
    print("DATA QUALITY REPORT")
    print("-" * 65)
    print(f"{'Dataset':<18}{'Total':<12}{'Valid':<12}{'Invalid':<12}")

    for name, (total, valid, invalid) in report.items():
        print(f"{name:<18}{total:<12}{valid:<12}{invalid:<12}")

    print("\nProcessed directory:", PROCESSED_DIR)
    print("Quarantine directory:", QUARANTINE_DIR)
    print("\nData Quality Validation Completed!")


if __name__ == "__main__":
    main()
