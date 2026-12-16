
import os
import pandas as pd

from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL

from src.warehouse.extract_data import extract_parquet


# --------------------------------------------------
# Advertiser Dimension
# --------------------------------------------------

def load_advertisers(advertisers_df, engine):

    advertisers_to_load = advertisers_df[
        ["advertiser_id", "advertiser_name", "country"]
    ].copy()

    advertisers_to_load["advertiser_id"] = (
        advertisers_to_load["advertiser_id"].astype(str)
    )

    with engine.begin() as connection:

        existing_df = pd.read_sql(
            text("SELECT advertiser_id FROM dim_advertiser"),
            connection
        )

        existing_ids = set(
            existing_df["advertiser_id"].astype(str)
        )

        new_advertisers = advertisers_to_load[
            ~advertisers_to_load["advertiser_id"].isin(existing_ids)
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


def get_advertiser_mapping(engine):

    query = """
        SELECT advertiser_id, advertiser_key
        FROM dim_advertiser
    """

    with engine.connect() as connection:
        return pd.read_sql(text(query), connection)


# --------------------------------------------------
# Campaign Dimension
# --------------------------------------------------

def load_campaigns(campaigns_df, mapping_df, engine):

    campaigns_df = campaigns_df.copy()
    mapping_df = mapping_df.copy()

    campaigns_df["campaign_id"] = (
        campaigns_df["campaign_id"].astype(str)
    )

    campaigns_df["advertiser_id"] = (
        campaigns_df["advertiser_id"].astype(str)
    )

    mapping_df["advertiser_id"] = (
        mapping_df["advertiser_id"].astype(str)
    )

    campaigns_with_keys = campaigns_df.merge(
        mapping_df,
        on="advertiser_id",
        how="left"
    )

    if campaigns_with_keys["advertiser_key"].isnull().any():
        raise ValueError("Missing advertiser mapping!")

    columns = [
        "campaign_id",
        "advertiser_key",
        "campaign_name",
        "budget",
        "status"
    ]

    campaigns_to_load = campaigns_with_keys[columns].copy()

    with engine.begin() as connection:

        existing_df = pd.read_sql(
            text("SELECT campaign_id FROM dim_campaign"),
            connection
        )

        existing_ids = set(
            existing_df["campaign_id"].astype(str)
        )

        new_campaigns = campaigns_to_load[
            ~campaigns_to_load["campaign_id"].isin(existing_ids)
        ]

        if not new_campaigns.empty:
            new_campaigns.to_sql(
                name="dim_campaign",
                con=connection,
                if_exists="append",
                index=False
            )

    print(f"New campaigns loaded: {len(new_campaigns)}")
    print(
        f"Existing campaigns skipped: "
        f"{len(campaigns_to_load) - len(new_campaigns)}"
    )


# --------------------------------------------------
# Date Dimension
# --------------------------------------------------

def load_dates(daily_performance_df, engine):

    dates_df = pd.DataFrame({
        "full_date": pd.to_datetime(
            daily_performance_df["impression_date"]
        ).dt.date.unique()
    })

    date_values = pd.to_datetime(dates_df["full_date"])

    dates_df["date_key"] = (
        date_values.dt.strftime("%Y%m%d").astype(int)
    )

    dates_df["day"] = date_values.dt.day
    dates_df["month"] = date_values.dt.month
    dates_df["month_name"] = date_values.dt.month_name()
    dates_df["quarter"] = date_values.dt.quarter
    dates_df["year"] = date_values.dt.year
    dates_df["day_name"] = date_values.dt.day_name()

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

    with engine.begin() as connection:

        existing_df = pd.read_sql(
            text("SELECT date_key FROM dim_date"),
            connection
        )

        existing_keys = set(
            existing_df["date_key"].astype(int)
        )

        new_dates = dates_to_load[
            ~dates_to_load["date_key"].isin(existing_keys)
        ]

        if not new_dates.empty:
            new_dates.to_sql(
                name="dim_date",
                con=connection,
                if_exists="append",
                index=False
            )

    print(f"New dates loaded: {len(new_dates)}")
    print(
        f"Existing dates skipped: "
        f"{len(dates_to_load) - len(new_dates)}"
    )


# --------------------------------------------------
# Daily Campaign Fact Table
# --------------------------------------------------

def load_fact_campaign_daily(daily_performance_df, engine):

    daily_performance_df = daily_performance_df.copy()

    if daily_performance_df.empty:
        raise ValueError(
            "Gold dataset is empty. Refusing to modify warehouse."
        )

    campaign_query = """
        SELECT campaign_id, campaign_key
        FROM dim_campaign
    """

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

    daily_performance_df["campaign_id"] = (
        daily_performance_df["campaign_id"].astype(str)
    )

    campaign_mapping["campaign_id"] = (
        campaign_mapping["campaign_id"].astype(str)
    )

    daily_performance_df["impression_date"] = (
        pd.to_datetime(
            daily_performance_df["impression_date"]
        ).dt.date
    )

    date_mapping["full_date"] = pd.to_datetime(
        date_mapping["full_date"]
    ).dt.date

    # Map campaign surrogate keys
    fact_df = daily_performance_df.merge(
        campaign_mapping,
        on="campaign_id",
        how="left",
        validate="many_to_one"
    )

    # Map date surrogate keys
    fact_df = fact_df.merge(
        date_mapping,
        left_on="impression_date",
        right_on="full_date",
        how="left",
        validate="many_to_one"
    )

    # Validate mappings
    if fact_df["campaign_key"].isnull().any():
        raise ValueError("Missing campaign key mapping!")

    if fact_df["date_key"].isnull().any():
        raise ValueError("Missing date key mapping!")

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

    fact_to_load = fact_df[columns].copy()

    # Validate campaign-date grain
    if fact_to_load.duplicated(
        subset=["date_key", "campaign_key"]
    ).any():
        raise ValueError("Duplicate campaign-date records found!")

    print("\nSynchronizing fact_campaign_daily...")
    print("Gold records to synchronize:", len(fact_to_load))

    # Synchronize fact table in one transaction
    with engine.begin() as connection:

        # Create temporary staging table using the warehouse schema
        connection.execute(text("""
            CREATE TEMP TABLE staging_fact_campaign_daily
            ON COMMIT DROP
            AS
            SELECT
                date_key,
                campaign_key,
                total_impressions,
                total_clicks,
                total_conversions,
                total_revenue,
                ctr,
                conversion_rate
            FROM fact_campaign_daily
            WITH NO DATA
        """))

        # Load current Gold snapshot into staging
        fact_to_load.to_sql(
            name="staging_fact_campaign_daily",
            con=connection,
            if_exists="append",
            index=False
        )

        # Update existing campaign-date records
        update_result = connection.execute(text("""
            UPDATE fact_campaign_daily AS target
            SET
                total_impressions = source.total_impressions,
                total_clicks = source.total_clicks,
                total_conversions = source.total_conversions,
                total_revenue = source.total_revenue,
                ctr = source.ctr,
                conversion_rate = source.conversion_rate
            FROM staging_fact_campaign_daily AS source
            WHERE
                target.date_key = source.date_key
                AND target.campaign_key = source.campaign_key
        """))

        updated_count = update_result.rowcount

        # Insert new campaign-date records
        insert_result = connection.execute(text("""
            INSERT INTO fact_campaign_daily (
                date_key,
                campaign_key,
                total_impressions,
                total_clicks,
                total_conversions,
                total_revenue,
                ctr,
                conversion_rate
            )
            SELECT
                source.date_key,
                source.campaign_key,
                source.total_impressions,
                source.total_clicks,
                source.total_conversions,
                source.total_revenue,
                source.ctr,
                source.conversion_rate
            FROM staging_fact_campaign_daily AS source
            WHERE NOT EXISTS (
                SELECT 1
                FROM fact_campaign_daily AS target
                WHERE
                    target.date_key = source.date_key
                    AND target.campaign_key = source.campaign_key
            )
        """))

        inserted_count = insert_result.rowcount

        # Remove fact records absent from the current Gold snapshot
        delete_result = connection.execute(text("""
            DELETE FROM fact_campaign_daily AS target
            WHERE NOT EXISTS (
                SELECT 1
                FROM staging_fact_campaign_daily AS source
                WHERE
                    source.date_key = target.date_key
                    AND source.campaign_key = target.campaign_key
            )
        """))

        deleted_count = delete_result.rowcount

    print("\nFACT TABLE SYNCHRONIZATION SUMMARY")
    print("----------------------------------")
    print("Records updated:", updated_count)
    print("Records inserted:", inserted_count)
    print("Obsolete records deleted:", deleted_count)
    print("Gold records synchronized:", len(fact_to_load))


# --------------------------------------------------
# Main ETL Pipeline
# --------------------------------------------------

if __name__ == "__main__":

    print("\n========== ETL STARTED ==========")

    connection_url = URL.create(
        "postgresql+psycopg2",
        username=os.environ.get("DB_USER", "postgres"),
        password=os.environ["DB_PASSWORD"],
        host=os.environ.get("DB_HOST", "172.24.0.1"),
        port=int(os.environ.get("DB_PORT", "5432")),
        database=os.environ.get(
            "DB_NAME", "adtech_warehouse"
        )
    )

    engine = create_engine(connection_url)

    try:
        # 1. Extract and load advertisers
        advertisers_df = extract_parquet(
            "data/silver/advertisers"
        )

        load_advertisers(advertisers_df, engine)

        # 2. Get advertiser surrogate key mapping
        mapping_df = get_advertiser_mapping(engine)

        print("\nAdvertiser Key Mapping:")
        print(mapping_df)

        # 3. Extract and load campaigns
        campaigns_df = extract_parquet(
            "data/silver/campaigns"
        )

        load_campaigns(campaigns_df, mapping_df, engine)

        # 4. Extract daily campaign performance
        daily_performance_df = extract_parquet(
            "data/gold/daily_campaign_performance"
        )

        # 5. Load date dimension
        load_dates(daily_performance_df, engine)

        # 6. Synchronize fact table with Gold
        load_fact_campaign_daily(
            daily_performance_df,
            engine
        )

        print("\n========== ETL COMPLETED ==========")

    finally:
        engine.dispose()
