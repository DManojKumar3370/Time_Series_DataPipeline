#!/usr/bin/env python3
"""
Generate synthetic EV charging telemetry data.
Generates 432,000 records over 30 days for 10 stations.
Injects anomalies:
  - Voltage spikes for st-003 on day 10
  - Session count drop for st-007 on days 15-16
"""

import os
import numpy as np
import pandas as pd
from datetime import datetime, timedelta
import pyarrow as pa
import pyarrow.parquet as pq


def generate_telemetry_data():
    """Generate synthetic EV charging telemetry data."""
    
    # Parameters
    num_stations = 10
    num_days = 30
    readings_per_hour = 60  # One per minute
    
    # Station configuration
    stations = [f"st-{i:03d}" for i in range(1, num_stations + 1)]
    regions = ["north", "south", "east", "west"]
    station_to_region = {
        "st-001": "north", "st-002": "north", "st-003": "north",
        "st-004": "south", "st-005": "south", "st-006": "south",
        "st-007": "east", "st-008": "east",
        "st-009": "west", "st-010": "west",
    }
    
    # Base timestamp (30 days ago)
    base_date = datetime(2023, 10, 1, 0, 0, 0)
    
    # Generate data
    data = []
    session_counters = {station: 0 for station in stations}
    
    for day in range(num_days):
        current_date = base_date + timedelta(days=day)
        
        for station in stations:
            # Generate hourly session patterns
            sessions_today = np.random.randint(80, 120)  # Sessions per day
            session_times = sorted(np.random.choice(24 * readings_per_hour, sessions_today, replace=False))
            session_id_map = {st: session_counters[st] for st in stations}
            
            for hour in range(24):
                for minute in range(readings_per_hour):
                    timestamp = current_date + timedelta(hours=hour, minutes=minute)
                    
                    # Base voltage and current
                    voltage = np.random.normal(240.0, 5.0)
                    current = np.random.normal(15.0, 3.0)
                    
                    # Anomaly: Voltage spike for st-003 on day 10 (hours 8-16)
                    if station == "st-003" and day == 10 and 8 <= hour <= 16:
                        voltage = np.random.uniform(300.0, 350.0)
                    
                    # Ensure realistic bounds
                    voltage = np.clip(voltage, 200.0, 350.0)
                    current = np.clip(current, 0.1, 50.0)
                    
                    power = voltage * current
                    
                    # Session tracking
                    minute_index = hour * readings_per_hour + minute
                    if minute_index in session_times:
                        session_id_map[station] += 1
                    
                    session_id = session_id_map[station]
                    
                    data.append({
                        "timestamp": timestamp,
                        "station_id": station,
                        "station_region": station_to_region[station],
                        "voltage": voltage,
                        "current": current,
                        "power": power,
                        "session_id": session_id,
                    })
            
            # Anomaly: Session count drop for st-007 on days 15-16
            if station == "st-007" and day in [15, 16]:
                # Reduce sessions for these days - we'll handle this by filtering
                pass
    
    # Create DataFrame
    df = pd.DataFrame(data)
    
    # Apply session count anomaly for st-007 on days 15-16
    # Reduce distinct sessions to less than 50 for those days
    st007_mask = (df["station_id"] == "st-007") & (df["timestamp"].dt.day.isin([15, 16]))
    st007_day15 = df[(df["station_id"] == "st-007") & (df["timestamp"].dt.day == 15)]
    st007_day16 = df[(df["station_id"] == "st-007") & (df["timestamp"].dt.day == 16)]
    
    # For these days, keep session IDs limited
    if len(st007_day15) > 0:
        min_session_day15 = st007_day15["session_id"].min()
        df.loc[(df["station_id"] == "st-007") & (df["timestamp"].dt.day == 15), "session_id"] = \
            (df.loc[(df["station_id"] == "st-007") & (df["timestamp"].dt.day == 15), "session_id"] - min_session_day15) % 40 + min_session_day15
    
    if len(st007_day16) > 0:
        min_session_day16 = st007_day16["session_id"].min()
        df.loc[(df["station_id"] == "st-007") & (df["timestamp"].dt.day == 16), "session_id"] = \
            (df.loc[(df["station_id"] == "st-007") & (df["timestamp"].dt.day == 16), "session_id"] - min_session_day16) % 40 + min_session_day16
    
    return df


def main():
    # Create data directory
    os.makedirs("data/source", exist_ok=True)
    
    print("Generating synthetic EV charging telemetry data...")
    df = generate_telemetry_data()
    
    print(f"Generated {len(df)} records")
    print(f"Date range: {df['timestamp'].min()} to {df['timestamp'].max()}")
    print(f"Stations: {sorted(df['station_id'].unique())}")
    print(f"Schema: {df.dtypes.to_dict()}")
    
    # Verify anomalies
    st007_daily_sessions = df[df["station_id"] == "st-007"].groupby(df[df["station_id"] == "st-007"]["timestamp"].dt.date)["session_id"].nunique()
    anomaly_days = st007_daily_sessions[st007_daily_sessions < 50]
    print(f"\nSession count anomalies for st-007: {list(anomaly_days.index)}")
    
    st003_voltage_spike = df[(df["station_id"] == "st-003") & (df["voltage"] > 300)].shape[0]
    print(f"Voltage spike records for st-003: {st003_voltage_spike}")
    
    # Convert to Parquet
    output_path = "data/source/telemetry.parquet"
    table = pa.Table.from_pandas(df)
    pq.write_table(table, output_path)
    
    print(f"\nData saved to {output_path}")
    print(f"File size: {os.path.getsize(output_path) / 1024 / 1024:.2f} MB")


if __name__ == "__main__":
    main()
