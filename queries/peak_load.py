#!/usr/bin/env python3
"""
Find peak load hour for given regions.
Queries the cold storage to find the hour (0-23) with highest average power.
"""

import sys
import json
import os
import glob
import pandas as pd
import pyarrow.dataset as ds


def find_peak_load(regions):
    """Find peak load hour for given regions."""
    
    # Use PyArrow Dataset to properly read partitioned Parquet files
    try:
        import pyarrow.parquet as pq
        import pyarrow.dataset as ds
        
        # Read partitioned dataset
        dataset = ds.dataset("data/cold_storage", format="parquet", partitioning="hive")
        df_all = dataset.to_pandas()
    except:
        # Fallback: manually extract partition columns from paths
        parquet_files = glob.glob("data/cold_storage/**/station_region=*/day=*/*.parquet", recursive=True)
        
        if not parquet_files:
            return {
                "error": "No cold storage data found"
            }
        
        # Read all data and extract partition columns from path
        dfs = []
        for file in parquet_files:
            try:
                df = pd.read_parquet(file)
                
                # Extract station_region and day from path
                parts = file.replace("\\", "/").split("/")
                region = None
                day = None
                for part in parts:
                    if part.startswith("station_region="):
                        region = part.split("=")[1]
                    elif part.startswith("day="):
                        day = part.split("=")[1]
                
                df["station_region"] = region
                df["day"] = day
                dfs.append(df)
            except:
                pass
        
        if not dfs:
            return {
                "error": "Failed to read cold storage data"
            }
        
        df_all = pd.concat(dfs, ignore_index=True)
    
    # Convert timestamp to datetime if needed
    if not pd.api.types.is_datetime64_any_dtype(df_all["timestamp"]):
        df_all["timestamp"] = pd.to_datetime(df_all["timestamp"])
    
    # Extract hour
    df_all["hour"] = df_all["timestamp"].dt.hour
    
    result = {}
    
    for region in regions:
        df_region = df_all[df_all["station_region"] == region]
        
        if df_region.empty:
            result[region] = {
                "peak_hour_utc": None,
                "message": f"No data found for region {region}"
            }
            continue
        
        # Group by hour and calculate average power
        hourly_power = df_region.groupby("hour")["power"].mean()
        
        # Find peak hour
        peak_hour = int(hourly_power.idxmax())
        peak_power = float(hourly_power.max())
        
        result[region] = {
            "peak_hour_utc": peak_hour,
            "avg_power_at_peak": peak_power
        }
    
    return result


def main():
    if len(sys.argv) < 2:
        print(json.dumps({
            "error": "Missing required arguments",
            "usage": "python queries/peak_load.py <region1> [region2] ..."
        }))
        sys.exit(1)
    
    regions = sys.argv[1:]
    
    result = find_peak_load(regions)
    print(json.dumps(result, default=str))


if __name__ == "__main__":
    main()
