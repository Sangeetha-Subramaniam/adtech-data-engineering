
import csv
import random
from pathlib import Path

random.seed(42)

# Project root directory
PROJECT_ROOT = Path(__file__).resolve().parents[2]

# Output directory
OUTPUT_DIR = PROJECT_ROOT / "data" / "raw"
OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

# Advertiser data
advertisers = [
    {"advertiser_id": 101, "advertiser_name": "Amazon", "country": "India"},
    {"advertiser_id": 102, "advertiser_name": "Flipkart", "country": "India"},
    {"advertiser_id": 103, "advertiser_name": "Nike", "country": "USA"},
    {"advertiser_id": 104, "advertiser_name": "Samsung", "country": "South Korea"},
    {"advertiser_id": 105, "advertiser_name": "Apple", "country": "USA"}
]

# Generate campaign data
campaigns = []

for campaign_id in range(1001, 1021):

    advertiser = random.choice(advertisers)

    campaigns.append({
        "campaign_id": campaign_id,
        "advertiser_id": advertiser["advertiser_id"],
        "campaign_name": f"Campaign_{campaign_id}",
        "budget": random.randint(10000, 100000),
        "status": random.choice(["ACTIVE", "PAUSED", "COMPLETED"])
    })


# Write advertiser CSV
with open(OUTPUT_DIR / "advertisers.csv", "w",
          newline="", encoding="utf-8") as file:

    writer = csv.DictWriter(file, fieldnames=advertisers[0].keys())
    writer.writeheader()
    writer.writerows(advertisers)


# Write campaign CSV
with open(OUTPUT_DIR / "campaigns.csv", "w",
          newline="", encoding="utf-8") as file:

    writer = csv.DictWriter(file, fieldnames=campaigns[0].keys())
    writer.writeheader()
    writer.writerows(campaigns)


print("Data generation completed!")
print("Advertisers:", len(advertisers))
print("Campaigns:", len(campaigns))
print("Output:", OUTPUT_DIR)
