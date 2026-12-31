# Modern Delta Lakehouse - NYC Yellow Taxi Analytics

An end-to-end data lakehouse project that ingests, validates, transforms, analyzes, and visualizes January 2025 NYC Yellow Taxi trip data. The repository demonstrates a practical Medallion Architecture (Bronze, Silver, and Gold) with Apache Spark, Delta Lake, and MinIO, followed by DuckDB analytical views and a Streamlit dashboard.

This project is a data engineering portfolio implementation for local analytics. It is not presented as a production deployment.

## Architecture

```mermaid
flowchart LR
    A[NYC Yellow Taxi Parquet<br/>January 2025] --> B[MinIO Object Storage<br/>taxi-lakehouse/raw]
    B --> C[Bronze<br/>Raw Delta table with ingestion metadata]
    C --> D[Silver<br/>Clean and excluded Delta tables]
    D --> E[Gold<br/>Daily, hourly, payment, and pickup aggregates]
    E --> F[Local Parquet exports]
    F --> G[DuckDB<br/>taxi_analytics.duckdb]
    G --> H[Streamlit Dashboard]
```

### Medallion layers

| Layer | Responsibility | Main storage location |
|---|---|---|
| Bronze | Reads the source Parquet file, adds `_ingested_at` and `_source_file`, and preserves the complete source dataset. | `s3a://taxi-lakehouse/bronze/yellow_taxi` |
| Silver | Applies validation and exclusion rules. Records that pass are written to the clean table; records that fail are retained separately with a rejection reason. | `s3a://taxi-lakehouse/silver/yellow_taxi` and `s3a://taxi-lakehouse/silver/excluded_records` |
| Gold | Filters the clean Silver data to January 2025 and creates analytical aggregates for daily performance, hourly demand, payment types, and pickup locations. | `s3a://taxi-lakehouse/gold/*` |

The Gold Delta tables are exported as local Parquet datasets and then registered as views by DuckDB for the dashboard and SQL analytics.

## Technology Stack

| Technology | Role |
|---|---|
| Apache Spark 3.5.5 | Distributed data processing and Delta table transformations |
| Delta Lake 3.2.0 | Transactional Bronze, Silver, and Gold table storage |
| MinIO | S3-compatible object storage for raw and Delta Lake data |
| DuckDB 1.1.3 | Local analytical engine and SQL views over Gold Parquet exports |
| Streamlit 1.41.1 | Interactive analytics dashboard |
| Python | Data ingestion, transformation, export, and analytics |
| Docker Compose | Runs the repository's Spark container |
| Pandas and PyArrow | Data-frame handling and Parquet support |
| boto3 | Uploading the source dataset to MinIO |

## Project Structure

```text
Modern-Delta-Lake/
├── dashboard/
│   └── app.py                  # Streamlit dashboard
├── docs/
│   └── data-quality-report.md  # Data-quality findings and reconciliation
├── ingestion/
│   └── upload_to_minio.py      # Uploads source Parquet to the MinIO raw bucket
├── scripts/
│   └── analyze_gold.py         # DuckDB SQL analysis of exported Gold datasets
├── transformations/
│   ├── bronze/
│   │   ├── ingest_bronze.py    # Creates the Bronze Delta table
│   │   └── verify_bronze.py    # Reads and samples the Bronze table
│   ├── silver/
│   │   ├── build_silver.py     # Creates clean and excluded Silver tables
│   │   ├── profile_bronze.py   # Profiles source quality anomalies
│   │   └── investigate_anomalies.py
│   ├── gold/
│   │   ├── build_gold.py       # Builds four January 2025 Gold datasets
│   │   └── export_gold.py      # Exports Gold tables to local Parquet
│   └── test_delta.py           # Verifies Spark can write and read Delta data
├── .env.example
├── .gitignore
├── docker-compose.yml
└── requirements.txt
```

Generated files and source data are intentionally outside version control:

```text
data/
├── raw/
├── lookup/
└── processed/
```

- `data/raw/yellow_tripdata_2025-01.parquet` is the source trip file expected by the upload script.
- `data/lookup/taxi_zone_lookup.csv` is the lookup file expected by `dashboard/app.py`.
- `data/processed/` contains exported Gold Parquet directories and the DuckDB database.

## Dataset

The source dataset is the NYC Taxi & Limousine Commission **Yellow Taxi trip records for January 2025**. The trip file must be stored as:

```text
data/raw/yellow_tripdata_2025-01.parquet
```

The lookup dataset contains the Taxi Zone locations used to map pickup location IDs to zone and borough names. Download it as `taxi_zone_lookup.csv` and store it as:

```text
data/lookup/taxi_zone_lookup.csv
```

Download both datasets from the official TLC source:

- [NYC TLC Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page)

Use the January 2025 Yellow Taxi Parquet file and the Taxi Zone lookup CSV made available on that page or from the linked TLC data locations.

## Getting Started

### Prerequisites

- Docker with Docker Compose
- Python 3.10 or later
- A running MinIO server with S3 API port `9000`
- Access to MinIO on `localhost:9000` from the host and as `host.docker.internal:9000` from the Spark container
- The January 2025 Yellow Taxi Parquet file and taxi zone lookup CSV

On native Linux Docker, ensure `host.docker.internal` is mapped to the Docker host gateway (for example in the Spark container configuration) if it is not already provided by your Docker environment. The Spark scripts use this hostname as configured.

The repository's `docker-compose.yml` defines only the `spark` service. It does not start a MinIO container, so start and configure MinIO separately and create the `taxi-lakehouse` bucket before running the upload script.

### 1. Clone and enter the repository

```bash
git clone https://github.com/Karim317/Modern-Delta-Lake.git
cd Modern-Delta-Lake
```

### 2. Create the local data directories

```bash
mkdir -p data/raw data/lookup data/processed
```

Place the downloaded files at the paths shown in [Dataset](#dataset).

### 3. Create the Python environment

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install --upgrade pip
python -m pip install -r requirements.txt
```

### 4. Configure environment variables

Copy the example file:

```bash
cp .env.example .env
```

Set private local values in `.env`. The file is excluded from Git by `.gitignore`:

```dotenv
MINIO_ROOT_USER=<your-local-minio-user>
MINIO_ROOT_PASSWORD=<your-local-minio-password>
```

Do not commit `.env` or real credentials. When running scripts on the host, load the environment variables:

```bash
set -a
source .env
set +a
```

Docker Compose loads the same variables for the `spark` service.

### 5. Start the Docker service

From the repository root:

```bash
docker compose up -d
docker compose ps
```

The Spark container is named `taxi_lakehouse_spark`.

To stop the service:

```bash
docker compose down
```

## Data Pipeline

### 1. Upload source data to MinIO

Before upload, ensure that the `taxi-lakehouse` bucket exists in MinIO.

After loading `.env`, run:

```bash
python ingestion/upload_to_minio.py
```

The script uploads:

```text
data/raw/yellow_tripdata_2025-01.parquet
→ s3://taxi-lakehouse/raw/yellow_tripdata_2025-01.parquet
```

### 2. Run Spark with the required libraries

Enter the Spark container and use `spark-submit`. The following package configuration provides Delta Lake and S3A/MinIO support:

```bash
docker compose exec spark spark-submit \
  --packages io.delta:delta-spark_2.12:3.2.0,org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262 \
  /opt/spark-apps/test_delta.py
```

The Spark container has mounted:

```text
./transformations → /opt/spark-apps
./data           → /opt/spark-data
./scripts        → /opt/spark-scripts
```

### 3. Bronze ingestion

```bash
docker compose exec spark spark-submit \
  --packages io.delta:delta-spark_2.12:3.2.0,org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262 \
  /opt/spark-apps/bronze/ingest_bronze.py

docker compose exec spark spark-submit \
  --packages io.delta:delta-spark_2.12:3.2.0,org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262 \
  /opt/spark-apps/bronze/verify_bronze.py
```

The Bronze script reads the raw Parquet from MinIO and writes a Delta table to `s3a://taxi-lakehouse/bronze/yellow_taxi`.

### 4. Bronze profiling and Silver transformation

```bash
docker compose exec spark spark-submit \
  --packages io.delta:delta-spark_2.12:3.2.0,org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262 \
  /opt/spark-apps/silver/profile_bronze.py

docker compose exec spark spark-submit \
  --packages io.delta:delta-spark_2.12:3.2.0,org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262 \
  /opt/spark-apps/silver/build_silver.py
```

The Silver transformation retains records that pass the data-quality rules and writes rejected records to `s3a://taxi-lakehouse/silver/excluded_records`.

Optional anomaly investigation:

```bash
docker compose exec spark spark-submit \
  --packages io.delta:delta-spark_2.12:3.2.0,org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262 \
  /opt/spark-apps/silver/investigate_anomalies.py
```

### 5. Gold transformation and export

```bash
docker compose exec spark spark-submit \
  --packages io.delta:delta-spark_2.12:3.2.0,org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262 \
  /opt/spark-apps/gold/build_gold.py

docker compose exec spark spark-submit \
  --packages io.delta:delta-spark_2.12:3.2.0,org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262 \
  /opt/spark-apps/gold/export_gold.py
```

Gold tables are written to:

```text
s3a://taxi-lakehouse/gold/daily_metrics
s3a://taxi-lakehouse/gold/hourly_demand
s3a://taxi-lakehouse/gold/payment_analysis
s3a://taxi-lakehouse/gold/pickup_location_metrics
```

The export script writes single-file Parquet directories under `data/processed/` on the host:

```text
data/processed/daily_metrics/
data/processed/hourly_demand/
data/processed/payment_analysis/
data/processed/pickup_location_metrics/
```

## Data Quality and Validation

The Bronze and Silver scripts preserve complete source lineage while separating invalid records. The Silver rules exclude records with:

- Missing pickup or dropoff timestamps
- Dropoff time at or before pickup time
- Missing or non-positive trip distance
- Missing or negative fare amount
- Missing or negative total amount

| Validation metric | Verified result |
|---|---:|
| Bronze records | 3,475,226 |
| Clean Silver records | 3,253,106 |
| Excluded records | 222,120 |
| Zero-fare records investigated | 592 |
| Gold daily metrics | 31 records |
| Gold hourly demand | 24 records |
| Gold payment analysis | 5 records |
| Gold pickup location metrics | 259 records |

The clean and excluded record counts reconcile exactly to the Bronze count. Zero-fare records were investigated and retained in Silver: some were associated with positive total amounts, so removing them solely based on `fare_amount == 0` could discard valid recorded revenue.

The Silver dataset contains 22 valid source records outside January reporting: 21 from December 31, 2024 and 1 from February 1, 2025. These remain in Silver. The Gold transformation applies an inclusive January 1 boundary and an exclusive February 1 boundary:

```text
tpep_pickup_datetime >= 2025-01-01
tpep_pickup_datetime <  2025-02-01
```

The Gold reconciliation checks passed. Daily, hourly, payment, and pickup-location aggregates account for the January reporting totals.

Full findings are documented in [`docs/data-quality-report.md`](docs/data-quality-report.md).

## Analytics with DuckDB

`scripts/analyze_gold.py` connects to `data/processed/taxi_analytics.duckdb`, creates views over the four exported Gold Parquet datasets, and runs SQL for:

- Overall trips, revenue, and average revenue
- Busiest pickup dates
- Highest-demand pickup hours
- Revenue and trip counts by payment type
- The ten busiest pickup locations

Run it from the repository root after the Gold export:

```bash
python scripts/analyze_gold.py
```

The script creates or updates:

```text
data/processed/taxi_analytics.duckdb
```

It creates DuckDB views named `daily_metrics`, `hourly_demand`, `payment_analysis`, and `pickup_location_metrics`.

## Streamlit Dashboard

The dashboard loads the Gold Parquet exports directly and enriches pickup metrics with the Taxi Zone lookup. It includes:

- Total trips, total revenue, average revenue per trip, and busiest-hour KPIs
- Busiest day and top pickup-zone insights
- Daily trip and revenue charts
- Hourly demand analysis
- Payment-type revenue analysis
- Top ten pickup zones with zone and borough details
- Trips and revenue grouped by borough

Launch it from the repository root:

```bash
streamlit run dashboard/app.py
```

Open:

```text
http://localhost:8501
```

The dashboard requires `data/processed/` to contain the exported Gold Parquet files and `data/lookup/taxi_zone_lookup.csv` to contain the Taxi Zone lookup.

## Results and Business Insights

All revenue figures below are in USD.

| KPI | Verified result |
|---|---:|
| Total January trips | 3,253,084 |
| Total revenue | $88,103,011.80 |
| Average revenue per trip | $27.08 |
| Busiest pickup date | January 25, 2025 |
| Busiest pickup zone | Midtown Center, Manhattan |

The busiest-day and busiest-zone metrics provide practical examples of how the Gold and DuckDB layers support operational analysis. The dashboard also exposes hourly, payment, zone, and borough patterns for further investigation.

## Data Storage and Security

- Raw source data is stored in MinIO under `taxi-lakehouse/raw`.
- Bronze, Silver, and Gold Delta tables are stored in separate prefixes in the `taxi-lakehouse` MinIO bucket.
- Gold exports are written to local Parquet directories under `data/processed/`.
- DuckDB analysis is stored in `data/processed/taxi_analytics.duckdb`.
- `.env` and `.env.*` are excluded by `.gitignore`, with `.env.example` retained as a safe template.
- Generated data, Parquet files, Delta directories, DuckDB databases, logs, virtual environments, and credentials are excluded from Git.

Use local, non-production credentials for the development environment. Never commit `.env` or credential values.

## Future Improvements

Realistic next steps for this project include:

- Orchestrating the full pipeline with Airflow or Prefect
- Adding scheduled or incremental Spark ingestion
- Creating automated unit and integration tests for transformation rules
- Adding automated Silver and Gold reconciliation tests
- Parameterizing the pipeline for additional months and taxi datasets
- Containerizing Streamlit and MinIO through the same Compose stack
- Publishing the dashboard and lakehouse components to a managed cloud environment
- Implementing data cataloging and centralized metadata management

## Author

[Karim317](https://github.com/Karim317)
