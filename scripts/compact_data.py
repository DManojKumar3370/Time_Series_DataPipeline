#!/usr/bin/env python3
"""
Compact raw data older than 7 days into hourly summaries.
Reads from cold_storage, aggregates, and writes to cold_storage_summary.
"""

import os
import sys
import glob
import shutil
from datetime import datetime, timedelta
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq


def compact_data():
    """Compact old raw data into hourly summaries."""
    
    # Find all Parquet files in cold storage
    parquet_files = glob.glob("data/cold_storage/**/station_region=*/day=*/*.parquet", recursive=True)
    
    if not parquet_files:
        print("No cold storage data found")
        return
    
    # Read all data
    print(f"Reading {len(parquet_files)} parquet files from cold storage...")
    dfs = []
    for file in parquet_files:
        try:
            df = pd.read_parquet(file)
            dfs.append(df)
        except Exception as e:
            print(f"Warning: Failed to read {file}: {e}")
    
    if not dfs:
        print("Failed to read any cold storage data")
        return
    
    df_all = pd.concat(dfs, ignore_index=True)
    print(f"Loaded {len(df_all)} total records")
    
    # Convert timestamp to datetime if needed
    if not pd.api.types.is_datetime64_any_dtype(df_all["timestamp"]):
        df_all["timestamp"] = pd.to_datetime(df_all["timestamp"])
    
    # Determine cutoff date (7 days before max timestamp)
    max_timestamp = df_all["timestamp"].max()
    cutoff_date = (max_timestamp - timedelta(days=7)).date()
    
    print(f"Max timestamp in data: {max_timestamp}")
    print(f"Compacting data older than: {cutoff_date}")
    
    # Filter data to compact (older than 7 days)
    df_all["date"] = df_all["timestamp"].dt.date
    df_old = df_all[df_all["date"] <= cutoff_date].copy()
    
    if df_old.empty:
        print("No data older than 7 days to compact")
        return
    
    print(f"Found {len(df_old)} records to compact")
    
    # Create summary: aggregate by hour
    df_old["hour"] = df_old["timestamp"].dt.hour
    df_old["day"] = df_old["timestamp"].dt.date
    
    summary = df_old.groupby(["station_region", "day", "hour"]).agg({
        "power": "mean",
        "voltage": "max",
        "session_id": "nunique"
    }).reset_index()
    
    summary.columns = ["station_region", "day", "hour", "avg_power", "max_voltage", "session_count"]
    summary["hour"] = summary["hour"].astype(int)
    
    print(f"Created {len(summary)} hourly summary records")
    
    # Write to cold_storage_summary
    os.makedirs("data/cold_storage_summary", exist_ok=True)
    
    print("Writing summary data to cold_storage_summary...")
    table = pa.Table.from_pandas(summary)
    pq.write_to_dataset(
        table,
        root_path="data/cold_storage_summary",
        partition_cols=["station_region", "day"]
    )
    
    print(f"Successfully wrote summaries to cold_storage_summary")
    
    # Optional: Remove original raw data for compacted days
    print("\nRemoving original raw data for compacted days...")
    for region in df_old["station_region"].unique():
        region_path = f"data/cold_storage/station_region={region}"
        if os.path.exists(region_path):
            for day in df_old[df_old["station_region"] == region]["day"].unique():
                day_path = os.path.join(region_path, f"day={day}")
                if os.path.exists(day_path):
                    shutil.rmtree(day_path)
                    print(f"  Removed {day_path}")
    
    print("\nCompaction complete!")
    
    # Verification
    print("\n=== Verification ===")
    summary_files = glob.glob("data/cold_storage_summary/**/station_region=*/day=*/*.parquet", recursive=True)
    print(f"Summary files created: {len(summary_files)}")
    
    raw_files = glob.glob("data/cold_storage/**/station_region=*/day=*/*.parquet", recursive=True)
    print(f"Raw files remaining: {len(raw_files)}")


def main():
    print("Starting data compaction process...\n")
    compact_data()


if __name__ == "__main__":
    main()
