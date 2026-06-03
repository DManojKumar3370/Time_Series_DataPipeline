#!/usr/bin/env python3
"""
Ingest telemetry data from source Parquet file to hot and cold storage.
- Hot storage: TimescaleDB (last 72 hours only)
- Cold storage: Partitioned Parquet files (all 30 days)
"""

import os
import sys
from datetime import datetime, timedelta
import pandas as pd
import pyarrow.parquet as pq
from sqlalchemy import create_engine, text
import psycopg2
from psycopg2 import sql


def get_db_connection():
    """Create database connection using environment variables."""
    from dotenv import load_dotenv
    load_dotenv()
    
    user = os.getenv("POSTGRES_USER", "postgres")
    password = os.getenv("POSTGRES_PASSWORD", "postgres")
    host = os.getenv("POSTGRES_HOST", "localhost")
    port = os.getenv("POSTGRES_PORT", "5432")
    db = os.getenv("POSTGRES_DB", "ev_charging")
    
    conn_string = f"postgresql://{user}:{password}@{host}:{port}/{db}"
    return create_engine(conn_string)


def setup_hot_storage():
    """Create TimescaleDB hypertable for telemetry data."""
    engine = get_db_connection()
    
    with engine.connect() as conn:
        # Create extension
        conn.execute(text("CREATE EXTENSION IF NOT EXISTS timescaledb;"))
        
        # Create table
        create_table_sql = """
        CREATE TABLE IF NOT EXISTS telemetry (
            timestamp TIMESTAMPTZ NOT NULL,
            station_id TEXT NOT NULL,
            station_region TEXT NOT NULL,
            voltage FLOAT8 NOT NULL,
            current FLOAT8 NOT NULL,
            power FLOAT8 NOT NULL,
            session_id INTEGER NOT NULL
        );
        """
        conn.execute(text(create_table_sql))
        
        # Create hypertable
        try:
            conn.execute(text("SELECT create_hypertable('telemetry', 'timestamp', if_not_exists => TRUE);"))
        except:
            pass
        
        # Create index
        try:
            conn.execute(text("CREATE INDEX IF NOT EXISTS idx_station_time ON telemetry (station_id, timestamp DESC);"))
        except:
            pass
        
        conn.commit()
    
    print("Hot storage (TimescaleDB) setup complete")


def write_to_hot_storage(df):
    """Write last 72 hours of data to hot storage."""
    if df.empty:
        print("No data to write to hot storage")
        return
    
    # Filter to last 72 hours
    max_timestamp = df["timestamp"].max()
    cutoff_time = max_timestamp - timedelta(hours=72)
    df_hot = df[df["timestamp"] >= cutoff_time].copy()
    
    print(f"Writing {len(df_hot)} records to hot storage (last 72 hours)")
    print(f"Time range: {df_hot['timestamp'].min()} to {df_hot['timestamp'].max()}")
    
    engine = get_db_connection()
    df_hot.to_sql("telemetry", engine, if_exists="append", index=False, method="multi")
    
    print(f"Successfully wrote {len(df_hot)} records to hot storage")


def write_to_cold_storage(df):
    """Write all data to cold storage with partitioning by region and day."""
    if df.empty:
        print("No data to write to cold storage")
        return
    
    os.makedirs("data/cold_storage", exist_ok=True)
    
    # Add day column for partitioning
    df["day"] = df["timestamp"].dt.date
    
    print(f"Writing {len(df)} records to cold storage (partitioned by region and day)")
    
    # Use PyArrow to write partitioned dataset
    import pyarrow as pa
    
    table = pa.Table.from_pandas(df)
    
    pq.write_to_dataset(
        table,
        root_path="data/cold_storage",
        partition_cols=["station_region", "day"],
        existing_data_behavior="delete_matching"
    )
    
    print(f"Successfully wrote {len(df)} records to cold storage")
    
    # Verify partition structure
    for region in df["station_region"].unique():
        region_path = f"data/cold_storage/station_region={region}"
        if os.path.exists(region_path):
            days = os.listdir(region_path)
            print(f"  Region {region}: {len(days)} day partitions")


def ingest_data():
    """Main ingestion logic."""
    
    # Check source file
    source_file = "data/source/telemetry.parquet"
    if not os.path.exists(source_file):
        print(f"Error: Source file {source_file} not found")
        print("Please run generate_data.py first")
        sys.exit(1)
    
    # Read source data
    print(f"Reading source data from {source_file}")
    df = pd.read_parquet(source_file)
    print(f"Loaded {len(df)} records")
    
    # Setup hot storage
    print("\nSetting up hot storage...")
    setup_hot_storage()
    
    # Write to hot storage (last 72 hours)
    print("\nWriting to hot storage...")
    write_to_hot_storage(df)
    
    # Write to cold storage (all data, partitioned)
    print("\nWriting to cold storage...")
    write_to_cold_storage(df)
    
    # Verification
    print("\n=== Verification ===")
    engine = get_db_connection()
    with engine.connect() as conn:
        result = conn.execute(text("SELECT COUNT(*) as count FROM telemetry;"))
        hot_count = result.fetchone()[0]
        print(f"Hot storage record count: {hot_count}")
        
        result = conn.execute(text("SELECT MIN(timestamp) as min_ts, MAX(timestamp) as max_ts FROM telemetry;"))
        min_ts, max_ts = result.fetchone()
        print(f"Hot storage time range: {min_ts} to {max_ts}")
        
        # Calculate expected 72-hour range
        max_data_ts = df["timestamp"].max()
        expected_min_ts = max_data_ts - timedelta(hours=72)
        print(f"Expected time range: {expected_min_ts} to {max_data_ts}")
    
    print("\nIngestion complete!")


if __name__ == "__main__":
    ingest_data()
