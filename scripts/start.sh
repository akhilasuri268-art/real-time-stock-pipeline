#!/bin/bash

# Start Real-Time Stock Pipeline
echo "🚀 Starting Real-Time Stock Pipeline..."

# Change to project directory
cd "$(dirname "$0")/.."

# Check if .env file exists
if [ ! -f .env ]; then
    echo "❌ .env file not found. Run ./scripts/setup.sh first."
    exit 1
fi

# Start infrastructure services first
echo "🔧 Starting infrastructure services..."
docker-compose -f docker/docker-compose.yml up -d postgres redis zookeeper kafka

# Wait for infrastructure to be ready
echo "⏳ Waiting for infrastructure services to be ready..."
sleep 30

# Check Kafka health
echo "🔍 Checking Kafka health..."
timeout=60
counter=0
while ! docker-compose -f docker/docker-compose.yml exec kafka kafka-broker-api-versions --bootstrap-server localhost:9092 > /dev/null 2>&1; do
    sleep 2
    counter=$((counter + 2))
    if [ $counter -ge $timeout ]; then
        echo "❌ Kafka failed to start within $timeout seconds"
        exit 1
    fi
done

# Start application services
echo "🔧 Starting application services..."
docker-compose -f docker/docker-compose.yml up -d

# Show running services
echo ""
echo "✅ Pipeline started successfully!"
echo ""
echo "📊 Services running:"
docker-compose -f docker/docker-compose.yml ps

echo ""
echo "🌐 Access URLs:"
echo "• Streamlit Dashboard: http://localhost:8501"
echo "• Grafana: http://localhost:3000 (admin/admin)"
echo "• Prometheus: http://localhost:9090"
echo "• Kafka UI: http://localhost:8080"
echo ""
echo "📝 View logs with: ./scripts/logs.sh"
echo "🛑 Stop pipeline with: ./scripts/stop.sh"