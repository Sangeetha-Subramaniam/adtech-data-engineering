
import csv
import random
from pathlib import Path
from datetime import datetime, timezone, timedelta

# --------------------------------------------------
# 1. Configuration
# --------------------------------------------------

random.seed(42)

PROJECT_ROOT = Path(__file__).resolve().parents[2]

DATA_DIR = PROJECT_ROOT / "data" / "raw"
DATA_DIR.mkdir(parents=True, exist_ok=True)

# Number of records to generate
TOTAL_IMPRESSIONS = 100_000
TOTAL_CLICKS = 20_000
TOTAL_CONVERSIONS = 5_000


# --------------------------------------------------
# 2. Read campaign master data
# --------------------------------------------------

campaign_file = DATA_DIR / "campaigns.csv"

with open(campaign_file, "r", newline="", encoding="utf-8") as file:
    reader = csv.DictReader(file)
    campaigns = list(reader)

campaign_ids = [
    int(campaign["campaign_id"])
    for campaign in campaigns
]

if not campaign_ids:
    raise ValueError("No campaigns found in campaigns.csv")

print(f"Loaded {len(campaign_ids)} campaigns")


# --------------------------------------------------
# 3. Generate impression events
# --------------------------------------------------

impressions = []

devices = ["Mobile", "Desktop", "Tablet"]
countries = ["India", "USA", "UK", "Germany", "Australia"]

current_time = datetime.now(timezone.utc)

for i in range(1, TOTAL_IMPRESSIONS + 1):

    event_time = current_time - timedelta(
        days=random.randint(1, 10),
        seconds=random.randint(0, 86400)
    )

    impression = {
        "impression_id": f"IMP-{i:06d}",
        "campaign_id": random.choice(campaign_ids),
        "user_id": f"USER-{random.randint(1, 20000)}",
        "event_timestamp": event_time.isoformat(),
        "device": random.choice(devices),
        "country": random.choice(countries)
    }

    impressions.append(impression)


# --------------------------------------------------
# 4. Generate click events
# --------------------------------------------------

selected_impressions = random.sample(
    impressions,
    TOTAL_CLICKS
)

clicks = []

for i, impression in enumerate(selected_impressions, start=1):

    impression_time = datetime.fromisoformat(
        impression["event_timestamp"]
    )

    click_time = impression_time + timedelta(
        minutes=random.randint(1, 120)
    )

    click = {
        "click_id": f"CLK-{i:06d}",
        "impression_id": impression["impression_id"],
        "campaign_id": impression["campaign_id"],
        "user_id": impression["user_id"],
        "event_timestamp": click_time.isoformat()
    }

    clicks.append(click)


# --------------------------------------------------
# 5. Generate conversion events
# --------------------------------------------------

selected_clicks = random.sample(
    clicks,
    TOTAL_CONVERSIONS
)

conversions = []

for i, click in enumerate(selected_clicks, start=1):

    click_time = datetime.fromisoformat(
        click["event_timestamp"]
    )

    conversion_time = click_time + timedelta(
        minutes=random.randint(1, 1440)
    )

    conversion = {
        "conversion_id": f"CON-{i:06d}",
        "click_id": click["click_id"],
        "campaign_id": click["campaign_id"],
        "user_id": click["user_id"],
        "conversion_timestamp": conversion_time.isoformat(),
        "revenue": round(random.uniform(100, 10000), 2)
    }

    conversions.append(conversion)


# --------------------------------------------------
# 6. Reusable CSV writer function
# --------------------------------------------------

def write_csv(file_path, records):

    if not records:
        raise ValueError(f"No records to write: {file_path}")

    with open(
        file_path,
        "w",
        newline="",
        encoding="utf-8"
    ) as file:

        writer = csv.DictWriter(
            file,
            fieldnames=records[0].keys()
        )

        writer.writeheader()
        writer.writerows(records)

    print(f"Created {file_path.name}: {len(records)} records")


# --------------------------------------------------
# 7. Write event datasets
# --------------------------------------------------

write_csv(DATA_DIR / "impressions.csv", impressions)
write_csv(DATA_DIR / "clicks.csv", clicks)
write_csv(DATA_DIR / "conversions.csv", conversions)


# --------------------------------------------------
# 8. Execution summary
# --------------------------------------------------

print("\nEvent data generation completed!")

print("Total impressions:", len(impressions))
print("Total clicks:", len(clicks))
print("Total conversions:", len(conversions))
