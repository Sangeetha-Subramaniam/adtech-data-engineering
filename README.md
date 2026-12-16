# AdTech Data Engineering Project

## 1. Project Overview

This project implements an end-to-end Data Engineering pipeline for processing digital advertising data and generating campaign and advertiser performance analytics.

The pipeline processes advertiser and campaign master data along with impression, click, and conversion events.

It uses Python, Pandas, AWS S3, PySpark, Apache Parquet, PostgreSQL, Apache Airflow, and Power BI to build a structured analytical data platform.

The project follows the **Bronze-Silver-Gold (Medallion) architecture** and includes data generation, data quality validation, distributed data processing, warehouse loading, workflow orchestration, data reconciliation, and business intelligence reporting.

## 2. Project Architecture

```text
                         AdTech Source Data
                                |
                                v
                         Data Generation
                             (Python)
                                |
                                v
                       Data Quality Checks
                                |
                                v
                         AWS S3 - Bronze
                            (Raw CSV)
                                |
                                v
                        AWS S3 - Silver
                      (Validated Parquet)
                                |
                                v
                        PySpark Processing
                                |
                                v
                           Gold Layer
                  (Campaign Performance Metrics)
                                |
                                v
                      PostgreSQL Warehouse
                           (Star Schema)
                                |
                                v
                        PostgreSQL Views
                                |
                                v
                           Power BI
                           Dashboard

                         Apache Airflow
                    Orchestrates Pipeline Tasks
```

Apache Airflow coordinates the pipeline tasks and their execution dependencies from data validation through warehouse reconciliation.

## 3. Technology Stack

| Technology | Purpose |
|---|---|
| Python | Data generation and pipeline development |
| Pandas | Data manipulation and validation |
| PySpark | Data processing and transformations |
| AWS S3 | Cloud data lake storage |
| Apache Parquet | Columnar data storage |
| PyArrow | Parquet data operations |
| PostgreSQL | Analytical data warehouse |
| SQLAlchemy | Database connectivity and ETL |
| psycopg2 | PostgreSQL driver |
| Apache Airflow | Workflow orchestration and scheduling |
| Maven | Java dependency management for Spark S3 integration |
| Power BI | Business intelligence and visualization |
| Git | Version control |

## 4. Data Sources

The project processes five datasets.

| Dataset | Description | Records |
|---|---|---:|
| Advertisers | Advertiser master information | 5 |
| Campaigns | Campaign details and advertiser relationships | 20 |
| Impressions | Ad impression events | 100,000 |
| Clicks | User click events | 20,000 |
| Conversions | Conversion events and revenue | 5,000 |

The event datasets represent the advertising activity used to calculate campaign performance metrics.

## 5. Data Lake Architecture

The data lake follows the Bronze-Silver-Gold Medallion architecture.

### Bronze Layer

- Stores raw source datasets in CSV format.
- Maintains separate datasets for advertisers, campaigns, impressions, clicks, and conversions.
- Acts as the initial data storage layer.
- Stores the raw datasets in AWS S3.

### Silver Layer

- Reads Bronze CSV datasets from AWS S3.
- Uses PySpark to process and transform source data.
- Applies explicit data types and timestamp parsing.
- Converts validated datasets into Apache Parquet format.
- Validates record counts and detects invalid data conversions.
- Stores processed datasets in AWS S3.

### Gold Layer

The Gold layer contains business-level analytical datasets generated using PySpark.

The daily campaign performance transformation:

- Reads impressions, clicks, and conversions from Silver.
- Joins event datasets using campaign relationships.
- Derives event dates from timestamps.
- Aggregates campaign metrics by date.
- Calculates click-through rate (CTR) and conversion rate.
- Writes the resulting analytical dataset in Parquet format.

### Verified Gold Dataset

| Metric | Value |
|---|---:|
| Daily campaign records | 220 |
| Total impressions | 100,000 |
| Total clicks | 20,000 |
| Total conversions | 5,000 |
| Total revenue | 25,135,094.42 |

## 6. Data Quality Validation

Data quality checks are implemented using Python and Pandas.

Checks include:

- Required field validation.
- Duplicate record validation.
- Foreign key validation.
- Timestamp validation.
- Event relationship validation.
- Invalid record separation using quarantine directories.

The Silver transformation also validates data type conversions and source-to-output record counts.

### Silver Data Validation Results

| Dataset | Records | Invalid Records |
|---|---:|---:|
| Advertisers | 5 | 0 |
| Campaigns | 20 | 0 |
| Clicks | 20,000 | 0 |
| Conversions | 5,000 | 0 |
| Impressions | 100,000 | 0 |

## 7. PySpark Transformations

PySpark is used to process Silver datasets and generate analytical outputs.

Key transformations include:

- Reading Parquet datasets from AWS S3.
- Joining impressions, clicks, and conversions.
- Deriving event dates from timestamps.
- Performing daily campaign aggregations.
- Calculating business performance metrics.
- Writing Gold analytical datasets in Parquet format.

### Business Metrics

| Metric | Description |
|---|---|
| Total Impressions | Total ad impressions |
| Total Clicks | Total clicks received |
| Total Conversions | Total attributed conversions |
| Total Revenue | Revenue generated through conversions |
| CTR | Click-through rate |
| Conversion Rate | Percentage of clicks that resulted in conversions |

### CTR Formula

```text
CTR = (Total Clicks / Total Impressions) * 100
```

### Conversion Rate Formula

```text
Conversion Rate = (Total Conversions / Total Clicks) * 100
```

## 8. PostgreSQL Data Warehouse

The Gold analytical datasets are loaded into PostgreSQL using Python and SQLAlchemy.

The warehouse follows a star schema design.

### Dimension Tables

- `dim_advertiser` – Advertiser information.
- `dim_campaign` – Campaign information and advertiser relationship.
- `dim_date` – Date attributes such as day, month, quarter, and year.

### Fact Table

- `fact_campaign_daily` – Daily campaign performance metrics.

**Fact table grain:** One record per campaign per date.

The fact table uses surrogate keys to reference campaign and date dimensions.

### Warehouse Loading

The ETL process:

1. Extracts Silver and Gold Parquet datasets.
2. Loads advertiser dimension records.
3. Loads campaign dimension records.
4. Loads date dimension records.
5. Maps business keys to warehouse surrogate keys.
6. Synchronizes daily campaign metrics in the fact table.

The fact loading process updates existing campaign-date records, inserts new records, and removes obsolete records that are absent from the current Gold snapshot.

## 9. Data Reconciliation

A reconciliation process validates consistency between Gold analytical data and PostgreSQL warehouse records.

The process:

1. Reads daily campaign performance from Gold Parquet.
2. Retrieves corresponding records from PostgreSQL.
3. Compares records using campaign ID and impression date.
4. Validates impressions, clicks, conversions, revenue, CTR, and conversion rate.
5. Identifies missing records and metric-level differences.

### Verified Reconciliation Results

| Validation | Result |
|---|---:|
| Gold Records | 220 |
| Warehouse Records | 220 |
| Matched Records | 220 |
| Gold-only Records | 0 |
| Warehouse-only Records | 0 |
| Metric Mismatches | 0 |

All 220 records matched successfully across the six validated metrics.

The reconciliation script also implements failure handling. If records or metric values do not match, it raises an exception so the Airflow task can fail.

## 10. Apache Airflow Orchestration

Apache Airflow is used to orchestrate and schedule the AdTech data pipeline.

**DAG Name:** `adtech_data_pipeline`

### DAG Execution Flow

1. Start Pipeline.
2. Source Data Quality Validation.
3. Bronze to Silver Transformation.
4. Silver to Gold Transformation.
5. PostgreSQL Connection Test.
6. Warehouse Loading.
7. Gold vs Warehouse Reconciliation.
8. End Pipeline.

The tasks are connected using Airflow task dependencies to maintain the execution order.

The DAG is configured with a daily schedule. The scheduled execution configuration has been tested successfully. Airflow's scheduler and required services must remain running for scheduled DAG runs to be created and executed.

### Full DAG Execution Verification

The complete DAG was successfully triggered and executed on December 16, 2026.

| Task | Status |
|---|---|
| Start Pipeline | Success |
| Validate Data | Success |
| Silver Transformation | Success |
| Gold Transformation | Success |
| PostgreSQL Connection Test | Success |
| Warehouse Loading | Success |
| Warehouse Reconciliation | Success |
| End Pipeline | Success |

**Overall DAG Run: SUCCESS**

Execution duration: Approximately 20 minutes.

## 11. Power BI Dashboard

Power BI is used for business reporting and visualization of AdTech campaign performance.

The dashboard connects to PostgreSQL views and presents advertiser and campaign performance metrics.

### Dashboard Preview

![AdTech Power BI Dashboard](powerbi/Dashboard_preview.png)

### Dashboard File

[Download AdTech Performance Dashboard (.pbix)](powerbi/AdTech_Performance_Dashboard.pbix)

### Dashboard Features

- Total Impressions.
- Total Clicks.
- Total Conversions.
- Total Revenue.
- Average CTR.
- Campaign-wise Impressions vs Clicks.
- Revenue by Advertiser.
- Daily Impressions vs Clicks Trend.
- Advertiser Details Table.
- Advertiser and Date Filters.

### Verified Dashboard Metrics

| Metric | Verified Value |
|---|---:|
| Total Impressions | 100,000 |
| Total Clicks | 20,000 |
| Total Conversions | 5,000 |
| Total Revenue | 25,135,094.42 |
| Average CTR | Approximately 20% |

The dashboard was refreshed, and the displayed KPI totals and PostgreSQL fact-table aggregates were verified.

## 12. Project Structure

```text
adtech-data-engineering/
│
├── dags/
│   └── adtech_pipeline.py
│
├── src/
│   ├── aws/
│   │   ├── convert_s3_csv_to_parquet.py
│   │   ├── download_s3_file.py
│   │   ├── list_s3_files.py
│   │   ├── read_s3_parquet.py
│   │   ├── read_s3_with_spark.py
│   │   └── upload_s3_file.py
│   │
│   ├── data_generator/
│   │   ├── generate_event_data.py
│   │   └── generate_master_data.py
│   │
│   ├── data_quality/
│   │   ├── validate_event_data.py
│   │   └── validate_silver_data.py
│   │
│   ├── transformations/
│   │   ├── daily_campaign_performance.py
│   │   ├── advertiser_performance.py
│   │   ├── campaign_performance.py
│   │   └── supporting transformation scripts
│   │
│   └── warehouse/
│       ├── extract_data.py
│       ├── transform_data.py
│       ├── reconcile_data.py
│       └── test_db_connection.py
│
├── powerbi/
│   ├── AdTech_Performance_Dashboard.pbix
│   ├── Dashboard_preview.png
│   └── README.md
│
├── requirements.txt
├── pom.xml
├── .gitignore
└── README.md
```

Generated data, local virtual environments, and downloaded Java dependency JARs are excluded from GitHub using `.gitignore`.

## 13. Local Setup

### Prerequisites

- Python environment compatible with the installed project dependencies.
- Java JDK 17.
- PostgreSQL.
- AWS credentials with appropriate S3 access.
- Apache Airflow.
- Maven.
- Git.
- Power BI Desktop (for dashboard viewing).

### 1. Clone the Repository

```bash
git clone https://github.com/Sangeetha-Subramaniam/adtech-data-engineering.git

cd adtech-data-engineering
```

### 2. Create a Python Virtual Environment

```bash
python -m venv venv
```

Activate the environment in Windows:

```powershell
.\venv\Scripts\Activate.ps1
```

### 3. Install Dependencies

```bash
python -m pip install -r requirements.txt
```

### 4. Configure AWS

Configure AWS credentials using an appropriate AWS CLI profile or IAM credentials.

Ensure the configured identity has the required permissions to read and write to the project's S3 bucket.

### 5. Configure Maven Dependencies

The Spark S3 integration uses Maven-managed dependencies.

The project includes `pom.xml` with the required Hadoop AWS dependency.

Ensure Maven is installed and available in the system PATH.

### 6. Configure PostgreSQL

Create the database:

```sql
CREATE DATABASE adtech_warehouse;
```

Configure the Airflow PostgreSQL connection using the connection ID:

```text
adtech_postgres
```

For standalone warehouse scripts, configure the required database environment variables:

```text
DB_USER
DB_PASSWORD
DB_HOST
DB_PORT
DB_NAME
```

Do not commit credentials or secret keys to Git.

### 7. Run Individual Pipeline Components

Run the scripts from the project root in the appropriate execution environment.

**Data quality validation:**

```bash
python -m src.data_quality.validate_event_data
```

**Bronze to Silver transformation:**

```bash
python src/aws/convert_s3_csv_to_parquet.py
```

**Silver to Gold transformation:**

```bash
python src/transformations/daily_campaign_performance.py
```

**Warehouse loading:**

```bash
python -m src.warehouse.transform_data
```

**Gold-to-Warehouse reconciliation:**

```bash
python -m src.warehouse.reconcile_data
```

### 8. Run the Airflow Pipeline

Set the Airflow DAG directory:

```bash
export AIRFLOW__CORE__DAGS_FOLDER=/mnt/d/adtech-data-engineering/dags
```

Start Airflow:

```bash
airflow standalone
```

The standalone command starts the local Airflow services, including the scheduler.

List available DAGs:

```bash
airflow dags list
```

Trigger the DAG manually:

```bash
airflow dags trigger adtech_data_pipeline
```

For daily scheduled runs, keep the Airflow scheduler and required services running. Ensure the required Python environments, AWS credentials, database connection, and project paths are configured before execution.

### 9. Open the Power BI Dashboard

Open `powerbi/AdTech_Performance_Dashboard.pbix` using Power BI Desktop.

Configure the PostgreSQL connection to the appropriate database and views.

Refresh the report to load the latest warehouse data.

## 14. Key Learnings

- Building an end-to-end AdTech data engineering pipeline.
- Working with Bronze, Silver, and Gold data lake architecture.
- Integrating AWS S3 with PySpark.
- Processing structured event data using PySpark.
- Working with Apache Parquet and date-based partitioning.
- Implementing data quality and validation checks.
- Designing a PostgreSQL star schema.
- Implementing ETL processes using Python and SQLAlchemy.
- Synchronizing warehouse fact tables.
- Orchestrating and scheduling pipeline tasks using Apache Airflow.
- Implementing Gold-to-Warehouse data reconciliation.
- Connecting PostgreSQL views to Power BI for analytics.

## 15. Project Status

### Implemented and Verified

- Data generation and source data quality validation.
- AWS S3 integration.
- Bronze, Silver, and Gold data lake processing.
- PySpark transformations and aggregations.
- PostgreSQL warehouse design and ETL.
- Fact-table synchronization.
- Apache Airflow DAG implementation and successful full execution.
- Daily scheduling configuration and scheduled execution testing.
- Warehouse reconciliation with 220 matched records and zero metric mismatches.
- Power BI dashboard creation and KPI validation.
- GitHub repository setup and project documentation.

---

**Project:** AdTech Data Engineering Project

**Architecture:** Bronze-Silver-Gold Medallion Architecture

**Primary Processing:** Python and PySpark

**Data Lake:** AWS S3

**Warehouse:** PostgreSQL

**Orchestration:** Apache Airflow

**Visualization:** Power BI