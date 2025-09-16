#!/bin/bash

# View Real-Time Stock Pipeline Logs
echo "📋 Real-Time Stock Pipeline Logs"
echo "================================"

# Change to project directory
cd "$(dirname "$0")/.."

# Function to show service logs
show_logs() {
    service_name="$1"
    echo ""
    echo "📋 $service_name logs:"
    echo "------------------------"
    docker-compose -f docker/docker-compose.yml logs --tail=20 "$service_name"
}

# Check if specific service is requested
if [ "$1" ]; then
    show_logs "$1"
else
    echo "Select a service to view logs:"
    echo "1. All services"
    echo "2. Stock Collector"
    echo "3. Stream Processor"
    echo "4. Database Storage"
    echo "5. Dashboard"
    echo "6. Kafka"
    echo "7. PostgreSQL"
    echo "8. Redis"
    echo ""
    read -p "Enter choice (1-8): " choice
    
    case $choice in
        1)
            docker-compose -f docker/docker-compose.yml logs --tail=10
            ;;
        2)
            show_logs "stock-collector"
            ;;
        3)
            show_logs "stream-processor"
            ;;
        4)
            show_logs "db-storage"
            ;;
        5)
            show_logs "dashboard"
            ;;
        6)
            show_logs "kafka"
            ;;
        7)
            show_logs "postgres"
            ;;
        8)
            show_logs "redis"
            ;;
        *)
            echo "Invalid choice"
            ;;
    esac
fi

echo ""
echo "💡 Usage: ./scripts/logs.sh [service-name]"
echo "   Example: ./scripts/logs.sh stock-collector"