# EV Charging Analytics Time-Series Data Pipeline

A comprehensive data pipeline demonstrating a hot/cold storage architecture for handling high-velocity time-series IoT data. This project processes simulated EV charging telemetry data from 10 stations over 30 days (432,000 records) with dual-write to both real-time and analytical storage layers.

## Architecture Overview

### Dual Storage Pattern

The system implements a lambda-like architecture with two storage tiers:

- **Hot Storage (TimescaleDB)**: Stores the last 72 hours of data optimized for real-time queries and alerting. Provides fast point lookups and recent time-window aggregations.
- **Cold Storage (Parquet Files)**: Stores all 30 days of data in partitioned columnar format, optimized for analytical queries and bulk operations.

### Data Flow

```
Data Generator (432,000 records)
    ↓
Ingestion Service
    ├→ Hot Storage: Last 72 hours (43,200 records)
    └→ Cold Storage: All 30 days (partitioned)
        ├→ Query Layer: Analytical queries
        └→ Compaction: Archive to summaries
```

## Technology Stack

- **Hot Storage**: TimescaleDB (PostgreSQL extension for time-series)
- **Cold Storage**: Apache Parquet with partition pruning
- **Query Engine**: DuckDB + SQLAlchemy
- **Container**: Docker + Docker Compose
- **Language**: Python 3.10

## Getting Started

### Prerequisites

- Docker and Docker Compose installed
- 2GB available disk space for data
- ~3-5 minutes for initial setup

### Quick Start

1. **Clone and setup**:
```bash
cd Time_Series_DataPipeline
docker-compose up --build -d
```

2. **Generate synthetic data**:
```bash
docker-compose exec data-tools python scripts/generate_data.py
```

Expected output: 432,000 records in `data/source/telemetry.parquet`

3. **Ingest to hot and cold storage**:
```bash
docker-compose exec data-tools python scripts/ingest_data.py
```

4. **Run queries**:

Query rolling average power:
```bash
docker-compose exec data-tools python queries/rolling_avg.py st-001 "2023-10-30T12:00:00"
```

Detect session anomalies:
```bash
docker-compose exec data-tools python queries/anomaly_detection.py st-007
```

Find peak load hours:
```bash
docker-compose exec data-tools python queries/peak_load.py north south
```

5. **Compact old data**:
```bash
docker-compose exec data-tools python scripts/compact_data.py
```

## Project Structure

```
Time_Series_DataPipeline/
├── docker-compose.yml          # Orchestration config
├── Dockerfile                  # Python service image
├── requirements.txt            # Python dependencies
├── .env.example                # Environment variables template
├── README.md                   # This file
├── SCALABILITY.md              # Scalability analysis
├── scripts/
│   ├── generate_data.py        # Synthetic data generator
│   ├── ingest_data.py          # Dual-write ingestion
│   └── compact_data.py         # Data lifecycle management
├── queries/
│   ├── rolling_avg.py          # 1-hour rolling average
│   ├── anomaly_detection.py    # Session count anomalies
│   └── peak_load.py            # Peak load analysis
└── data/
    ├── source/                 # Generated data
    ├── cold_storage/           # Raw partitioned data
    └── cold_storage_summary/   # Compacted summaries
```

## Component Details

### Data Generator (`generate_data.py`)

**Purpose**: Creates realistic, deterministic EV charging telemetry.

**Output**: Single Parquet file with 432,000 records
- **Schema**:
  - `timestamp`: UTC datetime
  - `station_id`: "st-001" through "st-010"
  - `station_region`: "north", "south", "east", "west"
  - `voltage`: Normally distributed around 240V
  - `current`: Normally distributed around 15A
  - `power`: Calculated as voltage × current
  - `session_id`: Unique charging session identifier

**Injected Anomalies**:
- **Voltage Spike** (st-003, day 10, hours 8-16): Voltage spikes to 300-350V
- **Session Count Drop** (st-007, days 15-16): Distinct sessions < 50/day (vs ~100 normally)

**Performance**: ~30-60 seconds for 432,000 records

### Ingestion Service (`ingest_data.py`)

**Purpose**: Implements dual-write pattern to hot and cold storage.

**Hot Storage Write**:
- Filters to last 72 hours (43,200 records expected)
- Uses SQLAlchemy to write to TimescaleDB
- Creates hypertable for efficient time-series queries
- Creates index on (station_id, timestamp)

**Cold Storage Write**:
- Writes all 30 days using PyArrow's partitioned dataset writer
- Partition scheme: `station_region=<region>/day=<YYYY-MM-DD>/`
- 4 region partitions × 30 days = 120 partition directories
- Enables partition pruning for fast analytical queries

**Verification**: Prints record counts and time ranges for both storages

### Query Layer

#### 1. Rolling Average (`rolling_avg.py`)

Calculates 1-hour rolling average power for a station.

**Usage**:
```bash
python queries/rolling_avg.py st-001 "2023-10-30T12:00:00"
```

**Output**:
```json
{
  "station_id": "st-001",
  "timestamp": "2023-10-30T12:00:00",
  "avg_power_1h": 3456.78,
  "window_start": "2023-10-30T11:00:00",
  "window_end": "2023-10-30T12:00:00",
  "record_count": 60
}
```

**Data Source**: Hot storage (TimescaleDB)
**Use Case**: Real-time monitoring, alerting on power spikes

#### 2. Anomaly Detection (`anomaly_detection.py`)

Detects days with unusual session counts using z-score method.

**Usage**:
```bash
python queries/anomaly_detection.py st-007
```

**Output**:
```json
{
  "station_id": "st-007",
  "anomalous_dates": ["2023-10-15", "2023-10-16"],
  "statistics": {
    "total_days": 30,
    "mean_daily_sessions": 100.5,
    "std_dev_sessions": 8.3,
    "anomaly_threshold_z_score": 2.0
  }
}
```

**Data Source**: Cold storage (Parquet files)
**Use Case**: Maintenance predictions, capacity planning

#### 3. Peak Load (`peak_load.py`)

Finds the hour of day (0-23 UTC) with highest average power per region.

**Usage**:
```bash
python queries/peak_load.py north south east west
```

**Output**:
```json
{
  "north": {
    "peak_hour_utc": 18,
    "avg_power_at_peak": 4200.5
  },
  "south": {
    "peak_hour_utc": 19,
    "avg_power_at_peak": 4150.3
  }
}
```

**Data Source**: Cold storage (Parquet files)
**Use Case**: Revenue optimization, grid planning

### Data Compaction (`compact_data.py`)

**Purpose**: Lifecycle management - compress old data from raw to summaries.

**Logic**:
1. Identifies raw data older than 7 days
2. Aggregates into hourly summaries
3. Writes to `cold_storage_summary/`
4. Optionally removes original raw partitions

**Output Schema**:
- `station_region`: Region identifier
- `day`: Date
- `hour`: Hour of day (0-23)
- `avg_power`: Average power during the hour
- `max_voltage`: Peak voltage during the hour
- `session_count`: Distinct charging sessions

**Partition Scheme**: Same as raw data - `station_region=<region>/day=<YYYY-MM-DD>/`

## Environment Configuration

Edit `.env.example` and copy to `.env` to customize:

```bash
# Database credentials
POSTGRES_USER=postgres
POSTGRES_PASSWORD=postgres
POSTGRES_DB=ev_charging
POSTGRES_HOST=hot-db
POSTGRES_PORT=5432

# Data retention policies
DATA_RETENTION_HOURS=72
RETENTION_DAYS=7
```

## Database Verification

Connect to TimescaleDB directly:

```bash
docker-compose exec hot-db psql -U postgres -d ev_charging
```

Useful queries:
```sql
-- Check table and hypertable status
SELECT * FROM timescaledb_information.hypertables;

-- Count records
SELECT COUNT(*) FROM telemetry;

-- Check time range
SELECT MIN(timestamp), MAX(timestamp) FROM telemetry;

-- Query by station
SELECT station_id, COUNT(*) as count FROM telemetry GROUP BY station_id;

-- Find voltage spikes
SELECT COUNT(*) FROM telemetry WHERE voltage > 300;
```

## Common Issues and Troubleshooting

### Database Connection Errors

**Problem**: "Connection refused" errors
**Solution**: Ensure database is healthy:
```bash
docker-compose ps
docker-compose logs hot-db
```

Wait for health check to pass (check mark):
```
hot-db    postgres   "docker-entrypoint.s..."   Up (healthy)
```

### Missing Data in Hot Storage

**Problem**: Expected 43,200 records but got fewer
**Solution**: Check data generation completed successfully and timestamp calculation:
```bash
docker-compose exec data-tools python -c "
import pandas as pd
df = pd.read_parquet('data/source/telemetry.parquet')
print(f'Total records: {len(df)}')
print(f'Date range: {df[\"timestamp\"].min()} to {df[\"timestamp\"].max()}')
print(f'Last 72h records: {len(df[df[\"timestamp\"] >= (df[\"timestamp\"].max() - pd.Timedelta(hours=72))])}')
"
```

### Slow Query Performance

**Problem**: Queries taking > 5 seconds
**Solution**: 
- Verify cold storage partitions exist: `ls -la data/cold_storage/`
- Check query is filtering on partition columns (station_region, day)
- For hot storage, verify index: `SELECT * FROM pg_indexes WHERE tablename = 'telemetry';`

### Disk Space Issues

**Problem**: Insufficient disk space
**Solution**: Run compaction more frequently or delete old partitions:
```bash
rm -rf data/cold_storage/station_region=*/day=2023-10-01
```

## Performance Metrics

Typical execution times (on modern hardware):

| Operation | Time | Notes |
|-----------|------|-------|
| Data generation (432K records) | 45-60s | 7-15MB Parquet file |
| Ingestion to hot storage | 5-10s | 43,200 inserts to TimescaleDB |
| Ingestion to cold storage | 10-20s | Partitioned write with PyArrow |
| Rolling average query | <100ms | Hot storage, indexed |
| Anomaly detection | 1-3s | Full scan of cold storage |
| Peak load query | 2-5s | Full scan of cold storage |
| Data compaction | 10-20s | Aggregation + partition write |

## Scalability Considerations

See [SCALABILITY.md](SCALABILITY.md) for detailed analysis of limitations at 100x scale and proposed redesign using distributed technologies.

## Key Learning Outcomes

After completing this project, you'll understand:

1. **Time-Series Data Patterns**: Handling sequential, high-velocity data with time-based partitioning
2. **Hot/Cold Architecture**: Balancing real-time and analytical workloads with separate storage tiers
3. **Data Partitioning**: Leveraging column-based storage and partition pruning for performance
4. **ETL Lifecycle**: Implementing data ingestion, transformation, and retention policies
5. **Operational Monitoring**: Real-time alerting vs. historical analysis trade-offs
6. **Scaling Strategies**: Understanding limitations of single-node systems and distributed alternatives

## References

- [TimescaleDB Documentation](https://docs.timescale.com/)
- [Apache Parquet Format](https://parquet.apache.org/)
- [DuckDB Documentation](https://duckdb.org/docs/)
- [Docker Compose Reference](https://docs.docker.com/compose/compose-file/)

## License

This project is provided as-is for educational purposes.
