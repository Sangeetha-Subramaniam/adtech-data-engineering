# End-to-End AdTech Data Engineering Pipeline

## Project Overview

This project implements an end-to-end data engineering pipeline for processing digital advertising event data and generating campaign and advertiser performance analytics.

The pipeline processes impression, click, and conversion events along with advertiser and campaign master data. It applies data quality validation, stores data in a Bronze-Silver-Gold data lake architecture, performs transformations using PySpark, and loads analytical results into a PostgreSQL data warehouse.

The goal is to transform raw advertising events into reliable, structured datasets that support business reporting and performance analysis.

## Architecture

```text
        Raw AdTech Data
               |
               v
       Data Generation
               |
               v
      Data Quality Checks
               |
               v
        Bronze Layer
        (Raw CSV Data)
               |
               v
        Silver Layer
   (Validated Parquet Data)
               |
               v
      PySpark Processing
      /       |        \
     v        v         v
Campaign    Daily    Advertiser
Performance Performance Performance
      \       |        /
               |
               v
           Gold Layer
               |
               v
       PostgreSQL Warehouse
               |
               v
       Analytical SQL Queries
```

## Technology Stack

| Technology | Purpose |
|---|---|
| Python | Data generation and pipeline development |
| Pandas | Data manipulation and validation |
| PySpark | Data processing and transformations |
| Apache Parquet | Columnar data storage |
| PyArrow | Parquet file operations |
| PostgreSQL | Analytical data warehouse |
| SQLAlchemy | Database connectivity and ETL |
| psycopg2 | PostgreSQL driver |
| Git | Version control |

## Data Sources

The project works with five datasets:

| Dataset | Description |
|---|---|
| Advertisers | Advertiser master information |
| Campaigns | Campaign details and advertiser relationships |
| Impressions | Ad impression events |
| Clicks | User click events |
| Conversions | Conversion events and revenue |

Initial dataset volume:

| Dataset | Records |
|---|---:|
| Advertisers | 5 |
| Campaigns | 20 |
| Impressions | 100,000 |
| Clicks | 20,000 |
| Conversions | 5,000 |

## Data Lake Architecture

The data lake follows a Bronze-Silver-Gold architecture.

### Bronze Layer

- Stores raw source datasets in CSV format.
- Maintains separate datasets for advertisers, campaigns, impressions, clicks, and conversions.
- Acts as the initial data storage layer.

### Silver Layer

- Stores validated and processed datasets in Parquet format.
- Applies data quality checks.
- Separates invalid records into quarantine.
- Uses date-based partitioning for event datasets.

Partitioning example:

```text
silver/
└── impressions/
    ├── event_date=2026-11-25/
    ├── event_date=2026-11-26/
    └── ...
```

### Gold Layer

Contains business-level analytical datasets:

| Dataset | Description |
|---|---|
| campaign_performance | Overall campaign performance |
| daily_campaign_performance | Daily campaign metrics |
| advertiser_performance | Advertiser-level performance |

## Data Quality

Data quality checks are applied to validate the incoming datasets.

Checks include:

- Required field validation
- Duplicate record validation
- Foreign key validation
- Timestamp validation
- Event relationship validation
- Invalid record separation using quarantine

## PySpark Transformations

PySpark is used to process Silver datasets and generate analytical outputs.

Key transformations include:

- Reading Silver datasets.
- Joining impressions, clicks, and conversions.
- Performing campaign-level aggregations.
- Generating daily campaign performance.
- Calculating advertiser-level performance.
- Writing analytical outputs in Parquet format.

### Business Metrics

| Metric | Description |
|---|---|
| Total Impressions | Total ad impressions |
| Total Clicks | Total clicks received |
| Total Conversions | Total attributed conversions |
| Total Revenue | Revenue generated through conversions |
| CTR | Click-through rate |
| Conversion Rate | Conversion rate based on impressions |

**CTR Formula:**

```text
CTR = (Total Clicks / Total Impressions) * 100
```

**Conversion Rate Formula:**

```text
Conversion Rate = (Total Conversions / Total Impressions) * 100
```

## PostgreSQL Data Warehouse

The Gold datasets are loaded into a PostgreSQL analytical warehouse using Python and SQLAlchemy.

The warehouse follows a star schema design.

### Data Reconciliation

A reconciliation process validates the consistency between Gold-layer analytical datasets and PostgreSQL warehouse records.

The process:

1. Reads daily campaign performance data from Gold Parquet storage.
2. Retrieves corresponding records from the warehouse using dimension table joins.
3. Compares records using campaign ID and impression date.
4. Validates impressions, clicks, conversions, revenue, CTR, and conversion rate.
5. Identifies missing records and metric-level differences.

**Validation Results:**

| Validation | Result |
|---|---:|
| Gold Records | 220 |
| Warehouse Records | 220 |
| Matched Records | 220 |
| Missing Records | 0 |
| Metric Mismatches | 0 |

All 220 records matched successfully across the six validated metrics.

### Dimension Tables

- `dim_advertiser` – Advertiser information.
- `dim_campaign` – Campaign information and advertiser relationship.
- `dim_date` – Date attributes such as day, month, quarter, and year.

### Fact Table

- `fact_campaign_daily` – Daily campaign performance metrics.

**Fact table grain:** One record per campaign per date.

The fact table uses surrogate keys to reference the campaign and date dimensions.

### Database Connectivity Verification

A standalone script validates PostgreSQL database connectivity using SQLAlchemy.

- Reads database credentials from the `DB_PASSWORD` environment variable.
- Establishes a connection to the `adtech_warehouse` database.
- Executes `SELECT version()` to verify the connection.
- Prints the PostgreSQL server version after a successful connection.

**Execution:**

```powershell
python -m src.warehouse.test_db_connection
```

## ETL Pipeline

The warehouse ETL process includes:

1. Extract Gold Parquet datasets.
2. Load advertiser dimension records.
3. Load campaign dimension records.
4. Load date dimension records.
5. Map business keys to warehouse surrogate keys.
6. Load daily campaign metrics into the fact table.
7. Reconcile Gold data against warehouse records.

### Warehouse ETL Execution

Run the warehouse extraction and loading scripts from the project root:

**1. Extract source datasets**

```powershell
python -m src.warehouse.extract_data
```

**2. Load dimension and fact tables**

```powershell
python -m src.warehouse.transform_data
```

**3. Reconcile Gold and Warehouse data**

```powershell
python -m src.warehouse.reconcile_data
```

**Note:** Set the `DB_PASSWORD` environment variable before executing the warehouse scripts.


## Project Structure

```text
adtech_data_engineering/
│
├── data/
│   ├── raw/
│   ├── bronze/
│   │   ├── advertisers/
│   │   ├── campaigns/
│   │   ├── impressions/
│   │   ├── clicks/
│   │   └── conversions/
│   │
│   ├── silver/
│   │   ├── advertisers/
│   │   ├── campaigns/
│   │   ├── impressions/
│   │   ├── clicks/
│   │   └── conversions/
│   │
│   ├── gold/
│   │   ├── campaign_performance/
│   │   ├── daily_campaign_performance/
│   │   ├── advertiser_performance/
│   │
│   ├── quarantine/
│   ├── processed/
│   └── data_quality/
│
├── src/
│   ├── data_generator/
│   │   ├── generate_event_data.py
│   │   └── generate_master_data.py
│   │
│   ├── data_quality/
│   │   └── validate_silver_data.py
│   │
│   ├── transformations/
│   │   ├── read_bronze_data.py
│   │   ├── write_silver_parquet.py
│   │   ├── read_silver_data.py
│   │   ├── join_event_data.py
│   │   ├── campaign_performance.py
│   │   ├── daily_campaign_performance.py
│   │   ├── advertiser_performance.py
│   │   └── verification scripts
│   │
│   ├── warehouse/
│   │   ├── extract_data.py
│   │   ├── transform_data.py
│   │   ├── reconcile_data.py
│   │   └── test_db_connection.py
│   │
│   └── __init__.py
│
├── tests/
├── logs/
├── requirements.txt
├── .gitignore
└── README.md
```

## Local Setup

### Prerequisites

- Python 3.13
- Java JDK 17
- PostgreSQL
- Git

### 1. Clone the Repository

```bash
git clone <your-github-repository-url>
cd adtech_data_engineering
```

### 2. Create a Virtual Environment

```bash
python -m venv venv
```

Activate it in Windows PowerShell:

```powershell
.\venv\Scripts\Activate.ps1
```

### 3. Install Dependencies

```bash
python -m pip install -r requirements.txt
```

### 4. Configure PostgreSQL

Create a database named:

```sql
CREATE DATABASE adtech_warehouse;
```

Configure the database connection using environment variables. Set `DB_PASSWORD` locally and do not commit credentials to Git.

### 5. Run the Pipeline

Run the Python scripts in the appropriate pipeline order:

1. Generate master and event data.
2. Run data quality validation.
3. Process Bronze datasets into Silver.
4. Generate Gold analytical datasets.
5. Execute warehouse ETL.
6. Run data reconciliation.

Refer to the scripts under `src/` for the individual pipeline stages.

## Key Learnings

- Building an end-to-end data engineering pipeline.
- Working with Bronze, Silver, and Gold data lake layers.
- Processing structured event data using PySpark.
- Understanding Parquet storage and date-based partitioning.
- Designing a PostgreSQL star schema.
- Implementing ETL processes using Python and SQLAlchemy.
- Writing analytical SQL queries.
- Validating data quality and reconciling warehouse data.

## Project Status

**Completed:**
- Data generation and data quality validation.
- Bronze, Silver, and Gold data lake processing.
- PySpark transformations and aggregations.
- PostgreSQL warehouse design and ETL.
- Gold-to-warehouse reconciliation.

**Planned:**
- AWS S3, Glue, and Athena integration.
- Workflow orchestration.
- Final analytics and project presentation.
