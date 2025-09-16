# 🚀 Deployment Guide

This guide covers different deployment options for the Real-Time Stock Analytics Pipeline.

## 🏠 Local Development Deployment

### Quick Start
```bash
# Setup and start
./scripts/setup.sh
./scripts/start.sh

# Access services
# Dashboard: http://localhost:8501
# Grafana: http://localhost:3000
# Prometheus: http://localhost:9090
```

### Manual Setup
```bash
# Create virtual environment
python3 -m venv venv
source venv/bin/activate

# Install dependencies
pip install -r requirements.txt

# Configure environment
cp .env.example .env
# Edit .env with your configuration

# Start with Docker Compose
docker-compose -f docker/docker-compose.yml up -d
```

## ☁️ Cloud Deployment

### AWS Deployment

#### Prerequisites
- AWS CLI configured
- Docker installed
- Terraform (optional, for infrastructure as code)

#### Using AWS ECS
```bash
# Build and push images to ECR
aws ecr get-login-password --region us-east-1 | docker login --username AWS --password-stdin <account-id>.dkr.ecr.us-east-1.amazonaws.com

# Tag and push images
docker tag real-time-stock-pipeline-collector:latest <account-id>.dkr.ecr.us-east-1.amazonaws.com/stock-pipeline-collector:latest
docker push <account-id>.dkr.ecr.us-east-1.amazonaws.com/stock-pipeline-collector:latest

# Deploy using ECS service definitions
aws ecs create-service --service-name stock-pipeline --task-definition stock-pipeline-task
```

#### AWS Resources Needed
- **ECS Cluster**: For container orchestration
- **RDS PostgreSQL**: Managed database
- **ElastiCache Redis**: Managed cache
- **MSK (Managed Kafka)**: Managed streaming
- **ALB**: Load balancer for web services
- **CloudWatch**: Monitoring and logging

### Google Cloud Platform

#### Using Google Kubernetes Engine (GKE)
```bash
# Create GKE cluster
gcloud container clusters create stock-pipeline-cluster \
    --num-nodes=3 \
    --machine-type=e2-standard-2 \
    --zone=us-central1-a

# Build and push to Container Registry
docker tag real-time-stock-pipeline-collector:latest gcr.io/PROJECT_ID/stock-pipeline-collector:latest
docker push gcr.io/PROJECT_ID/stock-pipeline-collector:latest

# Deploy using Kubernetes manifests
kubectl apply -f k8s/
```

#### GCP Resources Needed
- **GKE**: Kubernetes cluster
- **Cloud SQL PostgreSQL**: Managed database
- **Memorystore Redis**: Managed cache
- **Pub/Sub**: Message streaming (alternative to Kafka)
- **Cloud Load Balancing**: Traffic distribution
- **Cloud Monitoring**: Observability

### Azure Deployment

#### Using Azure Container Instances (ACI)
```bash
# Create resource group
az group create --name stock-pipeline-rg --location eastus

# Create container registry
az acr create --resource-group stock-pipeline-rg --name stockpipelineacr --sku Basic

# Build and push images
az acr build --registry stockpipelineacr --image stock-pipeline-collector:latest .

# Deploy container groups
az container create \
    --resource-group stock-pipeline-rg \
    --name stock-pipeline \
    --image stockpipelineacr.azurecr.io/stock-pipeline-collector:latest
```

## 🎯 Production Deployment Checklist

### Security
- [ ] Enable HTTPS/TLS encryption
- [ ] Use managed secrets (AWS Secrets Manager, etc.)
- [ ] Configure network security groups
- [ ] Enable authentication for dashboards
- [ ] Set up VPN or private networking
- [ ] Regular security updates

### Scalability
- [ ] Configure auto-scaling policies
- [ ] Set up load balancers
- [ ] Use managed database services
- [ ] Implement connection pooling
- [ ] Configure resource limits
- [ ] Plan for data partitioning

### Monitoring
- [ ] Set up centralized logging
- [ ] Configure alerting rules
- [ ] Monitor resource utilization
- [ ] Track business metrics
- [ ] Set up health checks
- [ ] Configure uptime monitoring

### Data Management
- [ ] Implement backup strategies
- [ ] Set up data retention policies
- [ ] Configure database maintenance
- [ ] Plan for disaster recovery
- [ ] Monitor data quality
- [ ] Implement archiving

### Performance
- [ ] Configure caching strategies
- [ ] Optimize database queries
- [ ] Tune Kafka configurations
- [ ] Monitor response times
- [ ] Set up CDN if needed
- [ ] Optimize container resources

## 🔧 Configuration Management

### Environment Variables
```bash
# Production example
DATABASE_URL=postgresql://user:pass@prod-db:5432/stock_pipeline
KAFKA_BOOTSTRAP_SERVERS=prod-kafka:9092
REDIS_HOST=prod-redis
LOG_LEVEL=WARNING
DEBUG=false
```

### Secrets Management
- Use cloud provider secret managers
- Never commit secrets to version control
- Rotate credentials regularly
- Use least privilege access

### Feature Flags
Consider implementing feature flags for:
- New data sources
- Experimental algorithms
- A/B testing
- Gradual rollouts

## 📊 Monitoring in Production

### Key Metrics to Monitor
- **System**: CPU, memory, disk, network
- **Application**: Response times, error rates, throughput
- **Business**: Data freshness, alert accuracy, user engagement
- **Infrastructure**: Database connections, queue lengths

### Alerting Rules
```yaml
# Example Prometheus alerting rules
groups:
- name: stock-pipeline
  rules:
  - alert: HighErrorRate
    expr: error_rate_percent > 5
    for: 5m
    annotations:
      summary: "High error rate in stock pipeline"
  
  - alert: DataLag
    expr: pipeline_lag_seconds > 300
    for: 2m
    annotations:
      summary: "Data processing lag detected"
```

## 🔄 CI/CD for Production

### GitHub Actions Production Workflow
```yaml
# Deploy to production on tag push
on:
  push:
    tags: ['v*']

jobs:
  deploy-production:
    runs-on: ubuntu-latest
    environment: production
    steps:
    - name: Deploy to ECS
      run: |
        aws ecs update-service \
          --cluster production \
          --service stock-pipeline \
          --force-new-deployment
```

### Blue-Green Deployment
1. Deploy new version to "green" environment
2. Run health checks and tests
3. Switch traffic from "blue" to "green"
4. Monitor for issues
5. Keep "blue" as rollback option

## 🆘 Troubleshooting

### Common Issues

#### High Memory Usage
```bash
# Check container memory
docker stats

# Optimize Python memory
export PYTHONUNBUFFERED=1
export MALLOC_TRIM_THRESHOLD=65536
```

#### Database Connection Issues
```bash
# Check connection pool
SELECT * FROM pg_stat_activity;

# Tune connection parameters
max_connections = 100
shared_buffers = 256MB
```

#### Kafka Lag
```bash
# Check consumer lag
kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group stock_processor_group

# Tune batch sizes
batch.size=16384
linger.ms=100
```

## 📝 Maintenance

### Regular Tasks
- [ ] Update dependencies
- [ ] Review logs for errors
- [ ] Monitor resource usage
- [ ] Update documentation
- [ ] Review security settings
- [ ] Performance tuning

### Backup Procedures
```bash
# Database backup
pg_dump stock_pipeline > backup_$(date +%Y%m%d).sql

# Configuration backup
tar -czf config_backup_$(date +%Y%m%d).tar.gz config/ .env
```

---

For specific deployment questions or issues, please check the troubleshooting section or open an issue on GitHub.