#!/bin/bash

# Real-Time Stock Pipeline Setup Script
echo "🚀 Setting up Real-Time Stock Pipeline..."

# Check if Docker is installed
if ! command -v docker &> /dev/null; then
    echo "❌ Docker is not installed. Please install Docker first."
    exit 1
fi

if ! command -v docker-compose &> /dev/null; then
    echo "❌ Docker Compose is not installed. Please install Docker Compose first."
    exit 1
fi

# Create .env file if it doesn't exist
if [ ! -f .env ]; then
    echo "📝 Creating .env file..."
    cat > .env << EOL
# API Keys
ALPHA_VANTAGE_API_KEY=your_alpha_vantage_key_here

# Database Configuration
DATABASE_URL=postgresql://stock_user:stock_password@localhost:5432/stock_pipeline

# Kafka Configuration
KAFKA_BOOTSTRAP_SERVERS=localhost:9092

# Redis Configuration
REDIS_HOST=localhost
REDIS_PORT=6379

# Monitoring
PROMETHEUS_PORT=9090
GRAFANA_PORT=3000
EOL
    echo "✅ .env file created. Please update with your API keys."
fi

# Create data directories
echo "📁 Creating data directories..."
mkdir -p data/{raw,processed}
mkdir -p logs

# Pull required Docker images
echo "📦 Pulling Docker images..."
docker-compose -f docker/docker-compose.yml pull

# Build custom images
echo "🔨 Building custom Docker images..."
docker-compose -f docker/docker-compose.yml build

echo "✅ Setup complete!"
echo ""
echo "🎯 Next steps:"
echo "1. Update .env file with your Alpha Vantage API key (optional)"
echo "2. Run: ./scripts/start.sh to start the pipeline"
echo "3. Access dashboard at: http://localhost:8501"
echo "4. Access Grafana at: http://localhost:3000 (admin/admin)"
echo "5. Access Prometheus at: http://localhost:9090"