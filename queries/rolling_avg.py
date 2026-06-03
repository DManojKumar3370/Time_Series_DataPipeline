#!/usr/bin/env python3
"""
Calculate 1-hour rolling average power for a given station and timestamp.
Queries the hot storage (last 72 hours).
"""

import sys
import json
import os
from datetime import datetime, timedelta
import pandas as pd
from sqlalchemy import create_engine, text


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


def calculate_rolling_avg(station_id, timestamp_str):
    """Calculate 1-hour rolling average power."""
    
    try:
        # Parse timestamp
        timestamp = datetime.fromisoformat(timestamp_str.replace('Z', '+00:00'))
    except:
        # Try alternative format
        try:
            timestamp = pd.to_datetime(timestamp_str)
        except:
            print(json.dumps({
                "error": f"Invalid timestamp format: {timestamp_str}",
                "expected_format": "ISO 8601 (e.g., 2023-10-30T12:00:00)"
            }))
            sys.exit(1)
    
    # Calculate 1-hour window
    start_time = timestamp - timedelta(hours=1)
    
    engine = get_db_connection()
    
    query = text("""
        SELECT 
            station_id,
            AVG(power) as avg_power_1h,
            MIN(timestamp) as window_start,
            MAX(timestamp) as window_end,
            COUNT(*) as record_count
        FROM telemetry
        WHERE station_id = :station_id
        AND timestamp > :start_time
        AND timestamp <= :end_time
        GROUP BY station_id
    """)
    
    with engine.connect() as conn:
        result = conn.execute(query, {
            "station_id": station_id,
            "start_time": start_time,
            "end_time": timestamp
        })
        row = result.fetchone()
    
    if row is None:
        result = {
            "station_id": station_id,
            "timestamp": timestamp.isoformat(),
            "avg_power_1h": None,
            "message": "No data available for this station and time window"
        }
    else:
        result = {
            "station_id": row[0],
            "timestamp": timestamp.isoformat(),
            "avg_power_1h": float(row[1]),
            "window_start": row[2].isoformat() if row[2] else None,
            "window_end": row[3].isoformat() if row[3] else None,
            "record_count": row[4]
        }
    
    return result


def main():
    if len(sys.argv) < 3:
        print(json.dumps({
            "error": "Missing required arguments",
            "usage": "python queries/rolling_avg.py <station_id> <timestamp>"
        }))
        sys.exit(1)
    
    station_id = sys.argv[1]
    timestamp = sys.argv[2]
    
    result = calculate_rolling_avg(station_id, timestamp)
    print(json.dumps(result))


if __name__ == "__main__":
    main()
