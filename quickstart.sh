#!/bin/bash
# Quick Start Guide for EV Charging Data Pipeline

set -e

echo "╔════════════════════════════════════════════════════════════════════════╗"
echo "║     EV Charging Data Pipeline - Quick Start                           ║"
echo "╚════════════════════════════════════════════════════════════════════════╝"

PROJECT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$PROJECT_DIR"

# Step 1: Environment Setup
echo ""
echo "📋 STEP 1: Setting up environment..."
if [ ! -f ".env" ]; then
    echo "  → Copying .env.example to .env..."
    cp .env.example .env
    echo "  ✅ Environment file created"
else
    echo "  ✅ Environment file already exists"
fi

# Step 2: Docker Compose
echo ""
echo "📋 STEP 2: Starting Docker containers..."
echo "  → This may take 2-3 minutes on first run..."
docker-compose up --build -d

# Wait for database
echo "  → Waiting for database to be ready..."
for i in {1..30}; do
    if docker-compose exec -T hot-db pg_isready -U postgres > /dev/null 2>&1; then
        echo "  ✅ Database is ready"
        break
    fi
    echo "  ⏳ Attempt $i/30..."
    sleep 2
done

# Step 3: Generate Data
echo ""
echo "📋 STEP 3: Generating synthetic data..."
docker-compose exec -T data-tools python scripts/generate_data.py

# Step 4: Ingest Data
echo ""
echo "📋 STEP 4: Ingesting data to hot and cold storage..."
docker-compose exec -T data-tools python scripts/ingest_data.py

# Step 5: Run Sample Queries
echo ""
echo "📋 STEP 5: Running sample queries..."

echo ""
echo "  → Query 1: Rolling average power for st-001"
docker-compose exec -T data-tools python queries/rolling_avg.py st-001 "2023-10-30T12:00:00"

echo ""
echo "  → Query 2: Anomaly detection for st-007"
docker-compose exec -T data-tools python queries/anomaly_detection.py st-007

echo ""
echo "  → Query 3: Peak load hours by region"
docker-compose exec -T data-tools python queries/peak_load.py north south east west

# Step 6: Compact Data
echo ""
echo "📋 STEP 6: Running data compaction..."
docker-compose exec -T data-tools python scripts/compact_data.py

# Summary
echo ""
echo "╔════════════════════════════════════════════════════════════════════════╗"
echo "║     ✅ Pipeline Setup Complete!                                       ║"
echo "╚════════════════════════════════════════════════════════════════════════╝"

echo ""
echo "📊 System Status:"
echo "  → Hot Storage: TimescaleDB at localhost:5432"
echo "  → Cold Storage: ./data/cold_storage/"
echo "  → Summaries: ./data/cold_storage_summary/"

echo ""
echo "🚀 Next Steps:"
echo "  1. Access database: docker-compose exec hot-db psql -U postgres -d ev_charging"
echo "  2. Browse cold storage: ls -la data/cold_storage/"
echo "  3. Run custom queries: docker-compose exec data-tools python queries/anomaly_detection.py st-005"
echo "  4. View logs: docker-compose logs -f data-tools"
echo "  5. Stop services: docker-compose down"

echo ""
echo "📚 Documentation:"
echo "  → README.md - Full project documentation"
echo "  → SCALABILITY.md - Scalability analysis and redesign"
