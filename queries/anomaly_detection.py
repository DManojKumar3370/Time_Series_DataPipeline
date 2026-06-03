#!/usr/bin/env python3
"""
Detect days with anomalous session counts for a station.
Uses z-score method: identifies days with session count z-score > 2.0
Queries the cold storage (all 30 days of Parquet files).
"""

import sys
import json
import os
import glob
import pandas as pd
import numpy as np
import pyarrow.parquet as pq


def detect_anomalies(station_id):
    """Detect anomalous session count days."""
    
    # Find all Parquet files in cold storage
    parquet_files = glob.glob("data/cold_storage/**/station_region=*/day=*/*.parquet", recursive=True)
    
    if not parquet_files:
        return {
            "station_id": station_id,
            "anomalous_dates": [],
            "message": "No cold storage data found"
        }
    
    # Read all data
    dfs = []
    for file in parquet_files:
        try:
            df = pd.read_parquet(file)
            dfs.append(df)
        except:
            pass
    
    if not dfs:
        return {
            "station_id": station_id,
            "anomalous_dates": [],
            "message": "Failed to read cold storage data"
        }
    
    df_all = pd.concat(dfs, ignore_index=True)
    
    # Filter to specific station
    df_station = df_all[df_all["station_id"] == station_id].copy()
    
    if df_station.empty:
        return {
            "station_id": station_id,
            "anomalous_dates": [],
            "message": f"No data found for station {station_id}"
        }
    
    # Convert timestamp to datetime if needed
    if not pd.api.types.is_datetime64_any_dtype(df_station["timestamp"]):
        df_station["timestamp"] = pd.to_datetime(df_station["timestamp"])
    
    # Group by day and count distinct session_ids
    df_station["day"] = df_station["timestamp"].dt.date
    daily_sessions = df_station.groupby("day")["session_id"].nunique().reset_index()
    daily_sessions.columns = ["day", "session_count"]
    
    # Calculate z-scores
    mean_sessions = daily_sessions["session_count"].mean()
    std_sessions = daily_sessions["session_count"].std()
    
    daily_sessions["z_score"] = (daily_sessions["session_count"] - mean_sessions) / std_sessions if std_sessions > 0 else 0
    
    # Identify anomalies (z-score > 2.0 in absolute value)
    anomalies = daily_sessions[np.abs(daily_sessions["z_score"]) > 2.0].copy()
    anomaly_dates = sorted([str(date) for date in anomalies["day"]])
    
    result = {
        "station_id": station_id,
        "anomalous_dates": anomaly_dates,
        "statistics": {
            "total_days": len(daily_sessions),
            "mean_daily_sessions": float(mean_sessions),
            "std_dev_sessions": float(std_sessions),
            "anomaly_threshold_z_score": 2.0
        }
    }
    
    if anomalies.empty:
        result["message"] = "No anomalies detected"
    else:
        result["anomalies_detail"] = [
            {
                "date": str(row["day"]),
                "session_count": int(row["session_count"]),
                "z_score": float(row["z_score"])
            }
            for _, row in anomalies.iterrows()
        ]
    
    return result


def main():
    if len(sys.argv) < 2:
        print(json.dumps({
            "error": "Missing required argument",
            "usage": "python queries/anomaly_detection.py <station_id>"
        }))
        sys.exit(1)
    
    station_id = sys.argv[1]
    
    result = detect_anomalies(station_id)
    print(json.dumps(result, default=str))


if __name__ == "__main__":
    main()
