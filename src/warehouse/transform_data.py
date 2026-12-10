import pandas as pd
from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL
import os
from src.warehouse.extract_data import extract_parquet

# PostgreSQL connection
connection_url = URL.create(
    "postgresql+psycopg2",
    username="postgres",
    password=os.environ["DB_PASSWORD"],
    host="localhost",
    port=5432,
    database="adtech_warehouse"
)

engine = create_engine(connection_url)


def get_advertiser_mapping():

    query = """
        SELECT advertiser_id, advertiser_key
        FROM dim_advertiser
    """

    with engine.connect() as connection:
        mapping_df = pd.read_sql(
            text(query),
            connection
        )

    return mapping_df

def load_advertisers(advertisers_df):

    columns = [
        "advertiser_id",
        "advertiser_name",
        "country"
    ]

    advertisers_to_load = advertisers_df[columns]

    existing_query = """
        SELECT advertiser_id
        FROM dim_advertiser
    """

    with engine.begin() as connection:

        existing_df = pd.read_sql(
            text(existing_query),
            connection
        )

        new_advertisers = advertisers_to_load[
            ~advertisers_to_load["advertiser_id"].isin(
                existing_df["advertiser_id"]
            )
        ]

        if not new_advertisers.empty:
            new_advertisers.to_sql(
                name="dim_advertiser",
                con=connection,
                if_exists="append",
                index=False
            )

    print(f"New advertisers loaded: {len(new_advertisers)}")
    print(
    f"Existing advertisers skipped: "
    f"{len(advertisers_to_load) - len(new_advertisers)}"
    )



def load_campaigns(campaigns_df, mapping_df):

    campaigns_with_keys = campaigns_df.merge(
        mapping_df,
        on="advertiser_id",
        how="left"
    )

    # Validate advertiser mapping
    if campaigns_with_keys["advertiser_key"].isnull().any():
        raise ValueError("Missing advertiser mapping!")

    columns = [
        "campaign_id",
        "advertiser_key",
        "campaign_name",
        "budget",
        "status"
    ]

    campaigns_to_load = campaigns_with_keys[columns]

    existing_query = """
        SELECT campaign_id
        FROM dim_campaign
    """

    with engine.begin() as connection:

        existing_df = pd.read_sql(
            text(existing_query),
            connection
        )

        new_campaigns = campaigns_to_load[
            ~campaigns_to_load["campaign_id"].isin(
                existing_df["campaign_id"]
            )
        ]

        if not new_campaigns.empty:
            new_campaigns.to_sql(
                name="dim_campaign",
                con=connection,
                if_exists="append",
                index=False
            )

    print(f"New campaigns loaded: {len(new_campaigns)}")
    print(f"Existing campaigns skipped: {len(campaigns_to_load) - len(new_campaigns)}")

def load_dates(daily_performance_df):

    dates_df = pd.DataFrame({
        "full_date": pd.to_datetime(
            daily_performance_df["impression_date"]
        ).dt.date.unique()
    })

    dates_df["date_key"] = pd.to_datetime(
        dates_df["full_date"]
    ).dt.strftime("%Y%m%d").astype(int)

    dates_df["day"] = pd.to_datetime(
        dates_df["full_date"]
    ).dt.day

    dates_df["month"] = pd.to_datetime(
        dates_df["full_date"]
    ).dt.month

    dates_df["month_name"] = pd.to_datetime(
        dates_df["full_date"]
    ).dt.month_name()

    dates_df["quarter"] = pd.to_datetime(
        dates_df["full_date"]
    ).dt.quarter

    dates_df["year"] = pd.to_datetime(
        dates_df["full_date"]
    ).dt.year

    dates_df["day_name"] = pd.to_datetime(
        dates_df["full_date"]
    ).dt.day_name()

    columns = [
        "date_key",
        "full_date",
        "day",
        "month",
        "month_name",
        "quarter",
        "year",
        "day_name"
    ]

    dates_to_load = dates_df[columns]

    existing_query = """
        SELECT date_key
        FROM dim_date
    """

    with engine.begin() as connection:

        existing_df = pd.read_sql(
            text(existing_query),
            connection
        )

        new_dates = dates_to_load[
            ~dates_to_load["date_key"].isin(
                existing_df["date_key"]
            )
        ]

        if not new_dates.empty:
            new_dates.to_sql(
                name="dim_date",
                con=connection,
                if_exists="append",
                index=False
            )

    print(f"New dates loaded: {len(new_dates)}")
    print(f"Existing dates skipped: {len(dates_to_load) - len(new_dates)}")

def load_fact_campaign_daily(daily_performance_df):

    # Get campaign surrogate key mapping
    campaign_query = """
        SELECT campaign_id, campaign_key
        FROM dim_campaign
    """

    # Get date key mapping
    date_query = """
        SELECT full_date, date_key
        FROM dim_date
    """

    with engine.connect() as connection:
        campaign_mapping = pd.read_sql(
            text(campaign_query), connection
        )

        date_mapping = pd.read_sql(
            text(date_query), connection
        )

    # Convert impression_date to date format
    daily_performance_df["impression_date"] = pd.to_datetime(
        daily_performance_df["impression_date"]
    ).dt.date

    # Map campaign_id to campaign_key
    fact_df = daily_performance_df.merge(
        campaign_mapping,
        on="campaign_id",
        how="left"
    )

    # Map impression_date to date_key
    fact_df = fact_df.merge(
        date_mapping,
        left_on="impression_date",
        right_on="full_date",
        how="left"
    )

    # Validate surrogate key mappings
    if fact_df["campaign_key"].isnull().any():
        raise ValueError("Missing campaign key mapping!")

    if fact_df["date_key"].isnull().any():
        raise ValueError("Missing date key mapping!")

    # Select fact table columns
    columns = [
        "date_key",
        "campaign_key",
        "total_impressions",
        "total_clicks",
        "total_conversions",
        "total_revenue",
        "ctr",
        "conversion_rate"
    ]

    fact_to_load = fact_df[columns]

    # Check duplicate grain
    if fact_to_load.duplicated(
        subset=["date_key", "campaign_key"]
    ).any():
        raise ValueError("Duplicate campaign-date records found!")

    with engine.begin() as connection:

        existing_query = """
            SELECT date_key, campaign_key
            FROM fact_campaign_daily
        """

        existing_df = pd.read_sql(
            text(existing_query), connection
        )

        existing_keys = existing_df.merge(
            fact_to_load[["date_key", "campaign_key"]],
            on=["date_key", "campaign_key"],
            how="inner"
        )

        if not existing_keys.empty:
            raise ValueError(
                "Fact records already exist. Duplicate loading prevented!"
            )

        fact_to_load.to_sql(
            name="fact_campaign_daily",
            con=connection,
            if_exists="append",
            index=False
        )

    print(f"Fact records loaded: {len(fact_to_load)}")


if __name__ == "__main__":

    # 1. Extract advertisers
    advertisers_df = extract_parquet(
        "data/silver/advertisers/data.parquet"
    )

    # 2. Load advertisers
    load_advertisers(advertisers_df)

    # 3. Get advertiser surrogate key mapping
    mapping_df = get_advertiser_mapping()

    print("\nAdvertiser Key Mapping:")
    print(mapping_df)

    # 4. Extract campaigns
    campaigns_df = extract_parquet(
        "data/silver/campaigns/data.parquet"
    )

    # 5. Load campaigns with advertiser keys
    load_campaigns(campaigns_df, mapping_df)

    # Extract daily campaign performance
    daily_performance_df = extract_parquet(
        "data/gold/daily_campaign_performance/data.parquet"
    )

    # Load date dimension
    load_dates(daily_performance_df)

    # Load fact table
    load_fact_campaign_daily(daily_performance_df)