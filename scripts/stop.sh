#!/bin/bash

# Stop Real-Time Stock Pipeline
echo "🛑 Stopping Real-Time Stock Pipeline..."

# Change to project directory
cd "$(dirname "$0")/.."

# Stop all services
docker-compose -f docker/docker-compose.yml down

echo "✅ Pipeline stopped successfully!"
echo ""
echo "🗑️  To remove volumes (will delete all data):"
echo "   docker-compose -f docker/docker-compose.yml down -v"
echo ""
echo "🔄 To restart:"
echo "   ./scripts/start.sh"