import json
import logging
from typing import Dict, List, Optional
from datetime import datetime
from sqlalchemy import create_engine, Column, Integer, String, Float, DateTime, Text, Boolean
from sqlalchemy.ext.declarative import declarative_base
from sqlalchemy.orm import sessionmaker, Session
from sqlalchemy.dialects.postgresql import JSONB
from kafka import KafkaConsumer
import pandas as pd
import os
from dotenv import load_dotenv

load_dotenv()

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

Base = declarative_base()

class RawStockData(Base):
    """Raw stock data from APIs"""
    __tablename__ = 'raw_stock_data'
    
    id = Column(Integer, primary_key=True, autoincrement=True)
    symbol = Column(String(10), nullable=False, index=True)
    timestamp = Column(DateTime, nullable=False, index=True)
    price = Column(Float, nullable=False)
    open_price = Column(Float)
    high_price = Column(Float)
    low_price = Column(Float)
    volume = Column(Integer)
    market_cap = Column(Float)
    pe_ratio = Column(Float)
    data_source = Column(String(50))
    data_quality_score = Column(Float)
    raw_data = Column(JSONB)  # Store complete raw data
    ingestion_timestamp = Column(DateTime, default=datetime.utcnow)

class ProcessedStockMetrics(Base):
    """Processed stock metrics and indicators"""
    __tablename__ = 'processed_stock_metrics'
    
    id = Column(Integer, primary_key=True, autoincrement=True)
    symbol = Column(String(10), nullable=False, index=True)
    timestamp = Column(DateTime, nullable=False, index=True)
    current_price = Column(Float, nullable=False)
    price_change_1m = Column(Float)
    price_change_5m = Column(Float)
    volatility_5m = Column(Float)
    volume_avg_ratio = Column(Float)
    momentum_indicator = Column(String(20))
    alert_triggers = Column(JSONB)
    processing_timestamp = Column(DateTime, default=datetime.utcnow)

class StockAlerts(Base):
    """Stock alerts and notifications"""
    __tablename__ = 'stock_alerts'
    
    id = Column(Integer, primary_key=True, autoincrement=True)
    symbol = Column(String(10), nullable=False, index=True)
    alert_type = Column(String(50), nullable=False)
    alert_message = Column(Text)
    price_at_alert = Column(Float)
    timestamp = Column(DateTime, nullable=False)
    is_resolved = Column(Boolean, default=False)
    created_at = Column(DateTime, default=datetime.utcnow)

class DataQualityLog(Base):
    """Data quality monitoring and logging"""
    __tablename__ = 'data_quality_log'
    
    id = Column(Integer, primary_key=True, autoincrement=True)
    table_name = Column(String(100), nullable=False)
    check_type = Column(String(50), nullable=False)
    check_result = Column(String(20), nullable=False)  # PASS, FAIL, WARNING
    details = Column(JSONB)
    records_checked = Column(Integer)
    issues_found = Column(Integer)
    timestamp = Column(DateTime, default=datetime.utcnow)

class DatabaseManager:
    """Manage database connections and operations"""
    
    def __init__(self, connection_string: str = None):
        if not connection_string:
            connection_string = os.getenv('DATABASE_URL', 
                'postgresql://user:password@localhost:5432/stock_pipeline')
        
        self.engine = create_engine(connection_string, echo=False)
        self.SessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=self.engine)
        
        # Create tables if they don't exist
        self.create_tables()
        
        logger.info("Database manager initialized successfully")
    
    def create_tables(self):
        """Create all database tables"""
        try:
            Base.metadata.create_all(bind=self.engine)
            logger.info("Database tables created/verified successfully")
        except Exception as e:
            logger.error(f"Error creating tables: {e}")
            raise
    
    def get_session(self) -> Session:
        """Get database session"""
        return self.SessionLocal()
    
    def insert_raw_stock_data(self, data: Dict) -> bool:
        """Insert raw stock data"""
        session = self.get_session()
        try:
            raw_data = RawStockData(
                symbol=data['symbol'],
                timestamp=datetime.fromisoformat(data['timestamp']),
                price=data['price'],
                open_price=data.get('open'),
                high_price=data.get('high'),
                low_price=data.get('low'),
                volume=data.get('volume'),
                market_cap=data.get('market_cap'),
                pe_ratio=data.get('pe_ratio'),
                data_source=data.get('data_source'),
                data_quality_score=data.get('data_quality_score', 1.0),
                raw_data=data
            )
            
            session.add(raw_data)
            session.commit()
            return True
            
        except Exception as e:
            logger.error(f"Error inserting raw stock data: {e}")
            session.rollback()
            return False
        finally:
            session.close()
    
    def insert_processed_metrics(self, metrics: Dict) -> bool:
        """Insert processed stock metrics"""
        session = self.get_session()
        try:
            processed_data = ProcessedStockMetrics(
                symbol=metrics['symbol'],
                timestamp=datetime.fromisoformat(metrics['timestamp']),
                current_price=metrics['current_price'],
                price_change_1m=metrics.get('price_change_1m'),
                price_change_5m=metrics.get('price_change_5m'),
                volatility_5m=metrics.get('volatility_5m'),
                volume_avg_ratio=metrics.get('volume_avg_ratio'),
                momentum_indicator=metrics.get('momentum_indicator'),
                alert_triggers=metrics.get('alert_triggers', [])
            )
            
            session.add(processed_data)
            session.commit()
            return True
            
        except Exception as e:
            logger.error(f"Error inserting processed metrics: {e}")
            session.rollback()
            return False
        finally:
            session.close()
    
    def insert_alert(self, alert_data: Dict) -> bool:
        """Insert stock alert"""
        session = self.get_session()
        try:
            for alert_type in alert_data['alerts']:
                alert = StockAlerts(
                    symbol=alert_data['symbol'],
                    alert_type=alert_type,
                    alert_message=f"{alert_type} alert for {alert_data['symbol']}",
                    price_at_alert=alert_data['price'],
                    timestamp=datetime.fromisoformat(alert_data['timestamp'])
                )
                session.add(alert)
            
            session.commit()
            return True
            
        except Exception as e:
            logger.error(f"Error inserting alert: {e}")
            session.rollback()
            return False
        finally:
            session.close()
    
    def log_data_quality_check(self, table_name: str, check_type: str, 
                              result: str, details: Dict, 
                              records_checked: int = 0, issues_found: int = 0) -> bool:
        """Log data quality check results"""
        session = self.get_session()
        try:
            quality_log = DataQualityLog(
                table_name=table_name,
                check_type=check_type,
                check_result=result,
                details=details,
                records_checked=records_checked,
                issues_found=issues_found
            )
            
            session.add(quality_log)
            session.commit()
            return True
            
        except Exception as e:
            logger.error(f"Error logging data quality check: {e}")
            session.rollback()
            return False
        finally:
            session.close()
    
    def get_recent_data(self, symbol: str, hours: int = 24) -> pd.DataFrame:
        """Get recent data for a symbol"""
        session = self.get_session()
        try:
            query = """
            SELECT symbol, timestamp, price, volume, 
                   price_change_1m, volatility_5m, momentum_indicator
            FROM processed_stock_metrics 
            WHERE symbol = :symbol 
            AND timestamp >= NOW() - INTERVAL ':hours hours'
            ORDER BY timestamp DESC
            """
            
            df = pd.read_sql(query, self.engine, params={
                'symbol': symbol, 
                'hours': hours
            })
            
            return df
            
        except Exception as e:
            logger.error(f"Error fetching recent data: {e}")
            return pd.DataFrame()
        finally:
            session.close()
    
    def run_data_quality_checks(self) -> Dict:
        """Run comprehensive data quality checks"""
        results = {}
        session = self.get_session()
        
        try:
            # Check for missing data
            missing_data_query = """
            SELECT symbol, COUNT(*) as missing_count
            FROM raw_stock_data 
            WHERE price IS NULL OR volume IS NULL 
            GROUP BY symbol
            """
            missing_data = pd.read_sql(missing_data_query, self.engine)
            results['missing_data'] = missing_data.to_dict('records')
            
            # Check for duplicate records
            duplicate_query = """
            SELECT symbol, timestamp, COUNT(*) as duplicate_count
            FROM raw_stock_data 
            GROUP BY symbol, timestamp 
            HAVING COUNT(*) > 1
            """
            duplicates = pd.read_sql(duplicate_query, self.engine)
            results['duplicates'] = duplicates.to_dict('records')
            
            # Check data freshness
            freshness_query = """
            SELECT symbol, MAX(timestamp) as latest_timestamp,
                   EXTRACT(EPOCH FROM (NOW() - MAX(timestamp)))/60 as minutes_old
            FROM raw_stock_data 
            GROUP BY symbol
            """
            freshness = pd.read_sql(freshness_query, self.engine)
            results['data_freshness'] = freshness.to_dict('records')
            
            # Check for anomalous values
            anomaly_query = """
            SELECT symbol, COUNT(*) as anomaly_count
            FROM raw_stock_data 
            WHERE price <= 0 OR volume < 0 
            GROUP BY symbol
            """
            anomalies = pd.read_sql(anomaly_query, self.engine)
            results['anomalies'] = anomalies.to_dict('records')
            
            # Log overall quality check
            total_issues = (len(results['missing_data']) + 
                          len(results['duplicates']) + 
                          len(results['anomalies']))
            
            quality_result = "PASS" if total_issues == 0 else "WARNING" if total_issues < 5 else "FAIL"
            
            self.log_data_quality_check(
                table_name="raw_stock_data",
                check_type="COMPREHENSIVE_CHECK",
                result=quality_result,
                details=results,
                issues_found=total_issues
            )
            
            logger.info(f"Data quality check completed. Status: {quality_result}")
            return results
            
        except Exception as e:
            logger.error(f"Error running data quality checks: {e}")
            return {}
        finally:
            session.close()

class KafkaToDatabase:
    """Consumer to store Kafka messages to database"""
    
    def __init__(self, db_manager: DatabaseManager, 
                 kafka_bootstrap_servers: str = 'localhost:9092'):
        self.db_manager = db_manager
        
        # Consumer for raw stock data
        self.raw_consumer = KafkaConsumer(
            'stock_data',
            bootstrap_servers=[kafka_bootstrap_servers],
            value_deserializer=lambda m: json.loads(m.decode('utf-8')),
            group_id='db_raw_consumer_group',
            enable_auto_commit=True
        )
        
        # Consumer for processed metrics
        self.metrics_consumer = KafkaConsumer(
            'processed_stock_data',
            bootstrap_servers=[kafka_bootstrap_servers],
            value_deserializer=lambda m: json.loads(m.decode('utf-8')),
            group_id='db_metrics_consumer_group',
            enable_auto_commit=True
        )
        
        # Consumer for alerts
        self.alerts_consumer = KafkaConsumer(
            'stock_alerts',
            bootstrap_servers=[kafka_bootstrap_servers],
            value_deserializer=lambda m: json.loads(m.decode('utf-8')),
            group_id='db_alerts_consumer_group',
            enable_auto_commit=True
        )
    
    def consume_raw_data(self):
        """Consume raw stock data and store to database"""
        logger.info("Starting raw data consumer...")
        
        try:
            for message in self.raw_consumer:
                data = message.value
                success = self.db_manager.insert_raw_stock_data(data)
                
                if success:
                    logger.debug(f"Stored raw data for {data['symbol']}")
                else:
                    logger.error(f"Failed to store raw data for {data['symbol']}")
                    
        except KeyboardInterrupt:
            logger.info("Stopping raw data consumer...")
        except Exception as e:
            logger.error(f"Error in raw data consumer: {e}")
        finally:
            self.raw_consumer.close()
    
    def consume_processed_metrics(self):
        """Consume processed metrics and store to database"""
        logger.info("Starting processed metrics consumer...")
        
        try:
            for message in self.metrics_consumer:
                metrics = message.value
                success = self.db_manager.insert_processed_metrics(metrics)
                
                if success:
                    logger.debug(f"Stored metrics for {metrics['symbol']}")
                else:
                    logger.error(f"Failed to store metrics for {metrics['symbol']}")
                    
        except KeyboardInterrupt:
            logger.info("Stopping processed metrics consumer...")
        except Exception as e:
            logger.error(f"Error in metrics consumer: {e}")
        finally:
            self.metrics_consumer.close()
    
    def consume_alerts(self):
        """Consume alerts and store to database"""
        logger.info("Starting alerts consumer...")
        
        try:
            for message in self.alerts_consumer:
                alert_data = message.value
                success = self.db_manager.insert_alert(alert_data)
                
                if success:
                    logger.info(f"Stored alert for {alert_data['symbol']}: {alert_data['alerts']}")
                else:
                    logger.error(f"Failed to store alert for {alert_data['symbol']}")
                    
        except KeyboardInterrupt:
            logger.info("Stopping alerts consumer...")
        except Exception as e:
            logger.error(f"Error in alerts consumer: {e}")
        finally:
            self.alerts_consumer.close()


if __name__ == "__main__":
    # Example usage
    db_manager = DatabaseManager()
    
    # Run data quality checks
    quality_results = db_manager.run_data_quality_checks()
    print("Data Quality Results:", quality_results)