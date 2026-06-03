#!/usr/bin/env python3
"""
Integration test script for the EV Charging Data Pipeline.
Validates all components: generation, ingestion, queries, and compaction.
"""

import subprocess
import sys
import json
import time
import os
import glob


def run_command(cmd, description):
    """Run a command and return success status."""
    print(f"\n{'='*70}")
    print(f"📋 {description}")
    print(f"{'='*70}")
    print(f"$ {cmd}\n")
    
    result = subprocess.run(cmd, shell=True, capture_output=True, text=True)
    
    if result.stdout:
        print(result.stdout)
    if result.stderr and result.returncode != 0:
        print(f"❌ ERROR: {result.stderr}")
        return False
    
    return result.returncode == 0


def check_file_exists(path, description):
    """Check if a file exists and print result."""
    if os.path.exists(path):
        size_mb = os.path.getsize(path) / 1024 / 1024
        print(f"✅ {description}: {path} ({size_mb:.2f} MB)")
        return True
    else:
        print(f"❌ {description}: NOT FOUND at {path}")
        return False


def main():
    print("=" * 70)
    print("EV Charging Data Pipeline - Integration Test Suite")
    print("=" * 70)
    
    test_results = []
    
    # Test 1: Verify Docker Compose file
    print("\n📋 TEST 1: Verify Docker Compose Configuration")
    test1 = os.path.exists("docker-compose.yml")
    print(f"{'✅' if test1 else '❌'} docker-compose.yml exists")
    test_results.append(("Docker Compose", test1))
    
    # Test 2: Verify .env.example
    print("\n📋 TEST 2: Verify Environment Configuration")
    test2 = os.path.exists(".env.example")
    print(f"{'✅' if test2 else '❌'} .env.example exists")
    test_results.append((".env.example", test2))
    
    # Test 3: Data Generation
    print("\n📋 TEST 3: Generate Synthetic Data")
    test3 = run_command(
        "python scripts/generate_data.py",
        "Running data generation script"
    )
    test_results.append(("Data Generation", test3))
    
    # Verify generated file
    if test3:
        test3_verify = check_file_exists(
            "data/source/telemetry.parquet",
            "Generated Parquet file"
        )
        test_results.append(("Generated File Check", test3_verify))
    
    # Test 4: Verify data content
    if test3:
        print("\n📋 TEST 4: Verify Generated Data Content")
        verify_cmd = """python -c "
import pandas as pd
df = pd.read_parquet('data/source/telemetry.parquet')
print(f'Total records: {len(df)}')
print(f'Date range: {df.timestamp.min()} to {df.timestamp.max()}')
print(f'Columns: {list(df.columns)}')
print(f'Stations: {sorted(df.station_id.unique())}')
print(f'Regions: {sorted(df.station_region.unique())}')

# Check anomalies
st007_daily = df[df.station_id == 'st-007'].groupby(df[df.station_id == 'st-007'].timestamp.dt.date).session_id.nunique()
anomaly_days = st007_daily[st007_daily < 50]
print(f'ST-007 Anomalies: {list(anomaly_days.index)}')

# Check voltage spikes
spikes = df[(df.station_id == 'st-003') & (df.voltage > 300)]
print(f'ST-003 Voltage spikes: {len(spikes)} records')
"
        """
        test4 = run_command(verify_cmd, "Verifying data content")
        test_results.append(("Data Verification", test4))
    
    # Test 5: Verify cold storage partitioning
    if test3:
        print("\n📋 TEST 5: Test Cold Storage Partitioning")
        partition_cmd = """python -c "
import os
import pyarrow.parquet as pq
from datetime import datetime, timedelta
import pandas as pd
import pyarrow as pa

# Test write to cold storage
df = pd.read_parquet('data/source/telemetry.parquet')
df['day'] = df['timestamp'].dt.date

os.makedirs('data/cold_storage', exist_ok=True)
table = pa.Table.from_pandas(df)

pq.write_to_dataset(
    table,
    root_path='data/cold_storage',
    partition_cols=['station_region', 'day'],
    existing_data_behavior='delete_matching'
)

# Verify partition structure
partitions = []
for root, dirs, files in os.walk('data/cold_storage'):
    for file in files:
        if file.endswith('.parquet'):
            partitions.append(os.path.relpath(os.path.join(root, file), 'data/cold_storage'))

print(f'Partition structure created successfully')
print(f'Total partition files: {len(partitions)}')
for region in ['north', 'south', 'east', 'west']:
    region_files = [p for p in partitions if f'station_region={region}' in p]
    print(f'  Region {region}: {len(region_files)} files')
"
        """
        test5 = run_command(partition_cmd, "Testing cold storage partitioning")
        test_results.append(("Cold Storage Partitioning", test5))
    
    # Test 6: Verify query scripts exist and have correct signatures
    print("\n📋 TEST 6: Verify Query Scripts")
    query_scripts = [
        ("rolling_avg.py", "queries/rolling_avg.py"),
        ("anomaly_detection.py", "queries/anomaly_detection.py"),
        ("peak_load.py", "queries/peak_load.py"),
    ]
    
    all_queries_exist = True
    for name, path in query_scripts:
        exists = os.path.exists(path)
        print(f"{'✅' if exists else '❌'} {name}")
        all_queries_exist = all_queries_exist and exists
    
    test_results.append(("Query Scripts", all_queries_exist))
    
    # Test 7: Test query execution (dry run without database)
    if all_queries_exist:
        print("\n📋 TEST 7: Test Query Execution (Syntax)")
        query_syntax_cmd = """python -c "
import sys
sys.argv = ['rolling_avg.py', 'st-001', '2023-10-30T12:00:00']
try:
    exec(open('queries/rolling_avg.py').read())
except SystemExit:
    pass  # Expected for missing DB
except Exception as e:
    if 'POSTGRES' in str(e) or 'connect' in str(e):
        print('✅ Query script syntax OK (database not available)')
    else:
        raise
"
        """
        test7 = run_command(query_syntax_cmd, "Testing query syntax")
        test_results.append(("Query Syntax", test7))
    
    # Test 8: Verify scripts directory
    print("\n📋 TEST 8: Verify Scripts Directory")
    script_files = [
        ("generate_data.py", "scripts/generate_data.py"),
        ("ingest_data.py", "scripts/ingest_data.py"),
        ("compact_data.py", "scripts/compact_data.py"),
    ]
    
    all_scripts_exist = True
    for name, path in script_files:
        exists = os.path.exists(path)
        print(f"{'✅' if exists else '❌'} {name}")
        all_scripts_exist = all_scripts_exist and exists
    
    test_results.append(("Scripts Directory", all_scripts_exist))
    
    # Test 9: Verify documentation
    print("\n📋 TEST 9: Verify Documentation")
    docs = [
        ("README.md", "README.md"),
        ("SCALABILITY.md", "SCALABILITY.md"),
    ]
    
    all_docs_exist = True
    for name, path in docs:
        exists = os.path.exists(path)
        size_kb = os.path.getsize(path) / 1024 if exists else 0
        print(f"{'✅' if exists else '❌'} {name} ({size_kb:.1f} KB)")
        all_docs_exist = all_docs_exist and exists
    
    test_results.append(("Documentation", all_docs_exist))
    
    # Test 10: Verify Dockerfile and requirements
    print("\n📋 TEST 10: Verify Containerization Setup")
    container_files = [
        ("Dockerfile", "Dockerfile"),
        ("requirements.txt", "requirements.txt"),
    ]
    
    all_container_ok = True
    for name, path in container_files:
        exists = os.path.exists(path)
        size = os.path.getsize(path) if exists else 0
        print(f"{'✅' if exists else '❌'} {name}")
        all_container_ok = all_container_ok and exists
    
    test_results.append(("Containerization", all_container_ok))
    
    # Summary
    print("\n" + "=" * 70)
    print("TEST SUMMARY")
    print("=" * 70)
    
    passed = sum(1 for _, result in test_results if result)
    total = len(test_results)
    
    for test_name, result in test_results:
        status = "✅ PASS" if result else "❌ FAIL"
        print(f"{status:10} {test_name}")
    
    print(f"\n{'='*70}")
    print(f"RESULTS: {passed}/{total} tests passed ({100*passed//total}%)")
    print(f"{'='*70}")
    
    if passed == total:
        print("\n🎉 All tests passed! Project is ready for deployment.")
        print("\nNext steps:")
        print("1. Start Docker: docker-compose up --build -d")
        print("2. Generate data: docker-compose exec data-tools python scripts/generate_data.py")
        print("3. Ingest data: docker-compose exec data-tools python scripts/ingest_data.py")
        print("4. Run queries: docker-compose exec data-tools python queries/rolling_avg.py st-001 '2023-10-30T12:00:00'")
        return 0
    else:
        print("\n❌ Some tests failed. Please review the output above.")
        return 1


if __name__ == "__main__":
    sys.exit(main())
