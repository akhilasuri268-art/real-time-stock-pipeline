import time
import logging
from typing import Dict, List
from datetime import datetime, timedelta
import psutil
from prometheus_client import start_http_server, Gauge, Counter, Histogram, Summary
from kafka import KafkaConsumer
import json
import threading
import redis
from sqlalchemy import create_engine, text
import os
from dotenv import load_dotenv

load_dotenv()

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class PrometheusMetricsCollector:
    """Collect and expose metrics for Prometheus monitoring"""
    
    def __init__(self, 
                 kafka_bootstrap_servers: str = 'localhost:9092',
                 redis_host: str = 'localhost',
                 redis_port: int = 6379,
                 db_url: str = None):
        
        # Prometheus metrics
        self.setup_prometheus_metrics()
        
        # Infrastructure connections
        self.setup_connections(kafka_bootstrap_servers, redis_host, redis_port, db_url)
        
        # Start metrics collection threads
        self.start_monitoring_threads()
        
        logger.info("Metrics collector initialized successfully")
    
    def setup_prometheus_metrics(self):
        """Initialize Prometheus metrics"""
        
        # System metrics
        self.cpu_usage = Gauge('system_cpu_usage_percent', 'CPU usage percentage')
        self.memory_usage = Gauge('system_memory_usage_percent', 'Memory usage percentage')
        self.disk_usage = Gauge('system_disk_usage_percent', 'Disk usage percentage')
        
        # Application metrics
        self.messages_processed = Counter('kafka_messages_processed_total', 
                                        'Total Kafka messages processed', ['topic'])
        self.processing_duration = Histogram('message_processing_duration_seconds',
                                           'Time spent processing messages', ['topic'])
        self.active_connections = Gauge('active_connections', 
                                      'Number of active connections', ['service'])
        
        # Stock data metrics
        self.stock_price_current = Gauge('stock_price_current', 
                                       'Current stock price', ['symbol'])
        self.stock_volume_current = Gauge('stock_volume_current',
                                        'Current trading volume', ['symbol'])
        self.price_change_1m = Gauge('stock_price_change_1m_percent',
                                   '1-minute price change percentage', ['symbol'])
        self.volatility_5m = Gauge('stock_volatility_5m',
                                 '5-minute volatility', ['symbol'])
        
        # Data quality metrics
        self.data_quality_score = Gauge('data_quality_score',
                                      'Data quality score', ['symbol', 'source'])
        self.data_freshness = Gauge('data_freshness_seconds',
                                  'Data freshness in seconds', ['symbol'])
        self.missing_data_count = Counter('missing_data_total',
                                        'Count of missing data points', ['table', 'column'])
        
        # Alert metrics
        self.alerts_triggered = Counter('alerts_triggered_total',
                                      'Total alerts triggered', ['symbol', 'alert_type'])
        self.alert_resolution_time = Histogram('alert_resolution_time_seconds',
                                             'Time to resolve alerts', ['alert_type'])
        
        # Pipeline metrics
        self.pipeline_lag = Gauge('pipeline_lag_seconds',
                                'Pipeline processing lag in seconds', ['stage'])
        self.error_rate = Gauge('error_rate_percent',
                              'Error rate percentage', ['service'])
        
        logger.info("Prometheus metrics initialized")
    
    def setup_connections(self, kafka_bootstrap_servers, redis_host, redis_port, db_url):
        """Setup connections to external services"""
        
        # Kafka consumer for monitoring
        try:
            self.kafka_consumer = KafkaConsumer(
                'processed_stock_data', 'stock_alerts',
                bootstrap_servers=[kafka_bootstrap_servers],
                value_deserializer=lambda m: json.loads(m.decode('utf-8')),
                group_id='metrics_monitoring_group',
                enable_auto_commit=True,
                consumer_timeout_ms=5000  # Non-blocking
            )
            logger.info("Kafka consumer for monitoring initialized")
        except Exception as e:
            logger.error(f"Failed to initialize Kafka consumer: {e}")
            self.kafka_consumer = None
        
        # Redis connection
        try:
            self.redis_client = redis.Redis(
                host=redis_host, 
                port=redis_port, 
                decode_responses=True
            )
            self.redis_client.ping()
            logger.info("Redis connection established")
        except Exception as e:
            logger.warning(f"Redis connection failed: {e}")
            self.redis_client = None
        
        # Database connection
        try:
            if not db_url:
                db_url = os.getenv('DATABASE_URL',
                    'postgresql://stock_user:stock_password@localhost:5432/stock_pipeline')
            self.db_engine = create_engine(db_url)
            logger.info("Database connection established")
        except Exception as e:
            logger.error(f"Database connection failed: {e}")
            self.db_engine = None
    
    def start_monitoring_threads(self):
        """Start background monitoring threads"""
        
        # System metrics thread
        system_thread = threading.Thread(target=self.collect_system_metrics, daemon=True)
        system_thread.start()
        
        # Kafka metrics thread
        if self.kafka_consumer:
            kafka_thread = threading.Thread(target=self.monitor_kafka_messages, daemon=True)
            kafka_thread.start()
        
        # Database metrics thread
        if self.db_engine:
            db_thread = threading.Thread(target=self.collect_database_metrics, daemon=True)
            db_thread.start()
        
        # Redis metrics thread
        if self.redis_client:
            redis_thread = threading.Thread(target=self.collect_redis_metrics, daemon=True)
            redis_thread.start()
        
        logger.info("Monitoring threads started")
    
    def collect_system_metrics(self):
        """Collect system resource metrics"""
        while True:
            try:
                # CPU usage
                cpu_percent = psutil.cpu_percent(interval=1)
                self.cpu_usage.set(cpu_percent)
                
                # Memory usage
                memory = psutil.virtual_memory()
                self.memory_usage.set(memory.percent)
                
                # Disk usage
                disk = psutil.disk_usage('/')
                disk_percent = (disk.used / disk.total) * 100
                self.disk_usage.set(disk_percent)
                
                logger.debug(f"System metrics - CPU: {cpu_percent}%, Memory: {memory.percent}%, Disk: {disk_percent}%")
                
            except Exception as e:
                logger.error(f"Error collecting system metrics: {e}")
            
            time.sleep(30)  # Collect every 30 seconds
    
    def monitor_kafka_messages(self):
        """Monitor Kafka message processing"""
        while True:
            try:
                message_batch = self.kafka_consumer.poll(timeout_ms=5000)
                
                for topic_partition, messages in message_batch.items():
                    topic = topic_partition.topic
                    
                    for message in messages:
                        start_time = time.time()
                        
                        # Process message for metrics
                        self.process_message_metrics(topic, message.value)
                        
                        # Record processing time
                        processing_time = time.time() - start_time
                        self.processing_duration.labels(topic=topic).observe(processing_time)
                        
                        # Count processed messages
                        self.messages_processed.labels(topic=topic).inc()
                
            except Exception as e:
                logger.error(f"Error monitoring Kafka messages: {e}")
                time.sleep(10)
    
    def process_message_metrics(self, topic: str, data: Dict):
        """Extract metrics from Kafka messages"""
        try:
            if topic == 'processed_stock_data':
                symbol = data.get('symbol')
                if symbol:
                    # Update stock metrics
                    self.stock_price_current.labels(symbol=symbol).set(data.get('current_price', 0))
                    self.price_change_1m.labels(symbol=symbol).set(data.get('price_change_1m', 0) * 100)
                    self.volatility_5m.labels(symbol=symbol).set(data.get('volatility_5m', 0))
                    
                    # Calculate data freshness
                    if 'timestamp' in data:
                        timestamp = datetime.fromisoformat(data['timestamp'])
                        freshness = (datetime.now() - timestamp).total_seconds()
                        self.data_freshness.labels(symbol=symbol).set(freshness)
            
            elif topic == 'stock_alerts':
                symbol = data.get('symbol')
                alerts = data.get('alerts', [])
                
                for alert_type in alerts:
                    self.alerts_triggered.labels(symbol=symbol, alert_type=alert_type).inc()
                    
        except Exception as e:
            logger.error(f"Error processing message metrics: {e}")
    
    def collect_database_metrics(self):
        """Collect database performance metrics"""
        while True:
            try:
                with self.db_engine.connect() as conn:
                    # Check database connections
                    result = conn.execute(text("SELECT count(*) FROM pg_stat_activity;"))
                    active_connections = result.scalar()
                    self.active_connections.labels(service='postgresql').set(active_connections)
                    
                    # Data quality checks
                    self.run_data_quality_checks(conn)
                    
                    # Pipeline lag calculation
                    self.calculate_pipeline_lag(conn)
                    
            except Exception as e:
                logger.error(f"Error collecting database metrics: {e}")
            
            time.sleep(60)  # Collect every minute
    
    def run_data_quality_checks(self, conn):
        """Run data quality checks and update metrics"""
        try:
            # Check for missing data
            missing_query = """
            SELECT symbol, COUNT(*) as missing_count 
            FROM raw_stock_data 
            WHERE price IS NULL OR volume IS NULL 
            AND timestamp > NOW() - INTERVAL '1 hour'
            GROUP BY symbol;
            """
            
            result = conn.execute(text(missing_query))
            for row in result:
                self.missing_data_count.labels(
                    table='raw_stock_data', 
                    column='price_volume'
                ).inc(row.missing_count)
            
            # Calculate overall data quality score
            quality_query = """
            SELECT symbol, AVG(data_quality_score) as avg_quality
            FROM raw_stock_data 
            WHERE timestamp > NOW() - INTERVAL '1 hour'
            GROUP BY symbol;
            """
            
            result = conn.execute(text(quality_query))
            for row in result:
                self.data_quality_score.labels(
                    symbol=row.symbol,
                    source='overall'
                ).set(row.avg_quality or 0)
                
        except Exception as e:
            logger.error(f"Error in data quality checks: {e}")
    
    def calculate_pipeline_lag(self, conn):
        """Calculate processing lag at different pipeline stages"""
        try:
            # Raw data ingestion lag
            raw_lag_query = """
            SELECT EXTRACT(EPOCH FROM (NOW() - MAX(ingestion_timestamp))) as lag_seconds
            FROM raw_stock_data;
            """
            
            result = conn.execute(text(raw_lag_query))
            raw_lag = result.scalar() or 0
            self.pipeline_lag.labels(stage='ingestion').set(raw_lag)
            
            # Processing lag
            processing_lag_query = """
            SELECT EXTRACT(EPOCH FROM (NOW() - MAX(processing_timestamp))) as lag_seconds
            FROM processed_stock_metrics;
            """
            
            result = conn.execute(text(processing_lag_query))
            processing_lag = result.scalar() or 0
            self.pipeline_lag.labels(stage='processing').set(processing_lag)
            
        except Exception as e:
            logger.error(f"Error calculating pipeline lag: {e}")
    
    def collect_redis_metrics(self):
        """Collect Redis performance metrics"""
        while True:
            try:
                info = self.redis_client.info()
                
                # Redis connections
                connected_clients = info.get('connected_clients', 0)
                self.active_connections.labels(service='redis').set(connected_clients)
                
                # Memory usage
                used_memory = info.get('used_memory', 0)
                max_memory = info.get('maxmemory', 1)
                if max_memory > 0:
                    memory_usage_percent = (used_memory / max_memory) * 100
                    # We could add a Redis-specific memory metric here
                
                logger.debug(f"Redis metrics - Connections: {connected_clients}, Memory: {used_memory}")
                
            except Exception as e:
                logger.error(f"Error collecting Redis metrics: {e}")
            
            time.sleep(30)
    
    def start_metrics_server(self, port: int = 8000):
        """Start Prometheus metrics HTTP server"""
        start_http_server(port)
        logger.info(f"Prometheus metrics server started on port {port}")
        
        # Keep the server running
        try:
            while True:
                time.sleep(1)
        except KeyboardInterrupt:
            logger.info("Metrics server shutting down...")

class HealthChecker:
    """Health check system for all pipeline components"""
    
    def __init__(self):
        self.health_status = Gauge('service_health', 'Service health status (1=healthy, 0=unhealthy)', ['service'])
        self.last_health_check = Gauge('last_health_check_timestamp', 'Timestamp of last health check', ['service'])
        
    def check_kafka_health(self, bootstrap_servers: str = 'localhost:9092') -> bool:
        """Check Kafka cluster health"""
        try:
            from kafka.admin import KafkaAdminClient
            admin_client = KafkaAdminClient(bootstrap_servers=[bootstrap_servers])
            metadata = admin_client.describe_cluster()
            
            self.health_status.labels(service='kafka').set(1)
            self.last_health_check.labels(service='kafka').set(time.time())
            return True
            
        except Exception as e:
            logger.error(f"Kafka health check failed: {e}")
            self.health_status.labels(service='kafka').set(0)
            return False
    
    def check_database_health(self, db_url: str) -> bool:
        """Check database health"""
        try:
            engine = create_engine(db_url)
            with engine.connect() as conn:
                conn.execute(text("SELECT 1"))
            
            self.health_status.labels(service='postgresql').set(1)
            self.last_health_check.labels(service='postgresql').set(time.time())
            return True
            
        except Exception as e:
            logger.error(f"Database health check failed: {e}")
            self.health_status.labels(service='postgresql').set(0)
            return False
    
    def check_redis_health(self, host: str = 'localhost', port: int = 6379) -> bool:
        """Check Redis health"""
        try:
            redis_client = redis.Redis(host=host, port=port)
            redis_client.ping()
            
            self.health_status.labels(service='redis').set(1)
            self.last_health_check.labels(service='redis').set(time.time())
            return True
            
        except Exception as e:
            logger.error(f"Redis health check failed: {e}")
            self.health_status.labels(service='redis').set(0)
            return False
    
    def run_all_health_checks(self):
        """Run all health checks periodically"""
        while True:
            try:
                self.check_kafka_health()
                
                db_url = os.getenv('DATABASE_URL', 
                    'postgresql://stock_user:stock_password@localhost:5432/stock_pipeline')
                self.check_database_health(db_url)
                
                self.check_redis_health()
                
                logger.info("Health checks completed")
                
            except Exception as e:
                logger.error(f"Error in health checks: {e}")
            
            time.sleep(30)  # Check every 30 seconds


if __name__ == "__main__":
    # Start metrics collector
    collector = PrometheusMetricsCollector()
    
    # Start health checker in separate thread
    health_checker = HealthChecker()
    health_thread = threading.Thread(target=health_checker.run_all_health_checks, daemon=True)
    health_thread.start()
    
    # Start metrics server (blocks)
    collector.start_metrics_server(port=8000)