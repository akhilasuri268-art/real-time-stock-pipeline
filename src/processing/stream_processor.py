import json
import logging
from typing import Dict, List, Optional
from datetime import datetime, timedelta
from kafka import KafkaConsumer, KafkaProducer
from collections import defaultdict, deque
import pandas as pd
import numpy as np
from dataclasses import dataclass
import redis
import os
from dotenv import load_dotenv

load_dotenv()

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

@dataclass
class StockMetrics:
    """Data class for calculated stock metrics"""
    symbol: str
    timestamp: str
    current_price: float
    price_change_1m: float
    price_change_5m: float
    volatility_5m: float
    volume_avg_ratio: float
    momentum_indicator: str
    alert_triggers: List[str]

class RealTimeStockProcessor:
    """Process real-time stock data streams and calculate metrics"""
    
    def __init__(self, 
                 kafka_bootstrap_servers: str = 'localhost:9092',
                 redis_host: str = 'localhost',
                 redis_port: int = 6379):
        
        # Kafka setup
        self.consumer = KafkaConsumer(
            'stock_data',
            bootstrap_servers=[kafka_bootstrap_servers],
            value_deserializer=lambda m: json.loads(m.decode('utf-8')),
            key_deserializer=lambda m: m.decode('utf-8') if m else None,
            group_id='stock_processor_group',
            enable_auto_commit=True
        )
        
        self.producer = KafkaProducer(
            bootstrap_servers=[kafka_bootstrap_servers],
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            key_serializer=lambda k: k.encode('utf-8') if k else None
        )
        
        # Redis for caching recent data
        try:
            self.redis_client = redis.Redis(
                host=redis_host, 
                port=redis_port, 
                decode_responses=True
            )
            self.redis_client.ping()
            logger.info("Connected to Redis successfully")
        except Exception as e:
            logger.warning(f"Redis connection failed: {e}")
            self.redis_client = None
        
        # In-memory storage for recent data (fallback)
        self.price_history = defaultdict(lambda: deque(maxlen=100))
        self.volume_history = defaultdict(lambda: deque(maxlen=20))
        
        # Alert thresholds
        self.price_change_threshold = 0.05  # 5% price change
        self.volume_spike_threshold = 2.0   # 2x average volume
        
    def process_message(self, message: Dict) -> Optional[StockMetrics]:
        """Process a single stock data message"""
        try:
            symbol = message.get('symbol')
            if not symbol:
                logger.warning("Message missing symbol")
                return None
            
            # Store in Redis cache
            self._cache_data(symbol, message)
            
            # Store in memory for calculations
            self.price_history[symbol].append({
                'timestamp': message['timestamp'],
                'price': message['price']
            })
            self.volume_history[symbol].append({
                'timestamp': message['timestamp'],
                'volume': message['volume']
            })
            
            # Calculate metrics
            metrics = self._calculate_metrics(symbol, message)
            
            # Check for alerts
            alerts = self._check_alerts(symbol, metrics)
            metrics.alert_triggers = alerts
            
            logger.info(f"Processed {symbol}: ${metrics.current_price:.2f}, "
                       f"1m change: {metrics.price_change_1m:.2%}")
            
            return metrics
            
        except Exception as e:
            logger.error(f"Error processing message: {e}")
            return None
    
    def _cache_data(self, symbol: str, data: Dict):
        """Cache data in Redis with expiration"""
        if not self.redis_client:
            return
        
        try:
            # Store latest data point
            key = f"stock:latest:{symbol}"
            self.redis_client.setex(key, 3600, json.dumps(data))  # 1 hour TTL
            
            # Store in time series for historical analysis
            ts_key = f"stock:timeseries:{symbol}"
            timestamp = int(datetime.now().timestamp())
            self.redis_client.zadd(ts_key, {json.dumps(data): timestamp})
            
            # Keep only last 24 hours of data
            cutoff = timestamp - (24 * 3600)
            self.redis_client.zremrangebyscore(ts_key, 0, cutoff)
            
        except Exception as e:
            logger.warning(f"Redis caching error: {e}")
    
    def _calculate_metrics(self, symbol: str, current_data: Dict) -> StockMetrics:
        """Calculate various financial metrics"""
        current_price = current_data['price']
        current_time = datetime.fromisoformat(current_data['timestamp'])
        
        # Get recent price history
        price_data = list(self.price_history[symbol])
        volume_data = list(self.volume_history[symbol])
        
        # Calculate price changes
        price_change_1m = self._calculate_price_change(price_data, current_time, minutes=1)
        price_change_5m = self._calculate_price_change(price_data, current_time, minutes=5)
        
        # Calculate volatility (standard deviation of returns)
        volatility_5m = self._calculate_volatility(price_data, current_time, minutes=5)
        
        # Calculate volume metrics
        volume_avg_ratio = self._calculate_volume_ratio(volume_data, current_data['volume'])
        
        # Determine momentum
        momentum = self._determine_momentum(price_change_1m, price_change_5m, volatility_5m)
        
        return StockMetrics(
            symbol=symbol,
            timestamp=current_data['timestamp'],
            current_price=current_price,
            price_change_1m=price_change_1m,
            price_change_5m=price_change_5m,
            volatility_5m=volatility_5m,
            volume_avg_ratio=volume_avg_ratio,
            momentum_indicator=momentum,
            alert_triggers=[]
        )
    
    def _calculate_price_change(self, price_data: List[Dict], 
                               current_time: datetime, minutes: int) -> float:
        """Calculate price change over specified time period"""
        if len(price_data) < 2:
            return 0.0
        
        cutoff_time = current_time - timedelta(minutes=minutes)
        
        # Find price closest to cutoff time
        reference_price = None
        for data_point in price_data:
            point_time = datetime.fromisoformat(data_point['timestamp'])
            if point_time >= cutoff_time:
                reference_price = data_point['price']
                break
        
        if reference_price is None:
            reference_price = price_data[0]['price']  # Use oldest available
        
        current_price = price_data[-1]['price']
        return (current_price - reference_price) / reference_price
    
    def _calculate_volatility(self, price_data: List[Dict], 
                             current_time: datetime, minutes: int) -> float:
        """Calculate price volatility (standard deviation of returns)"""
        if len(price_data) < 3:
            return 0.0
        
        cutoff_time = current_time - timedelta(minutes=minutes)
        
        # Get recent prices
        recent_prices = []
        for data_point in price_data:
            point_time = datetime.fromisoformat(data_point['timestamp'])
            if point_time >= cutoff_time:
                recent_prices.append(data_point['price'])
        
        if len(recent_prices) < 2:
            return 0.0
        
        # Calculate returns
        returns = []
        for i in range(1, len(recent_prices)):
            ret = (recent_prices[i] - recent_prices[i-1]) / recent_prices[i-1]
            returns.append(ret)
        
        return float(np.std(returns)) if returns else 0.0
    
    def _calculate_volume_ratio(self, volume_data: List[Dict], current_volume: int) -> float:
        """Calculate current volume vs recent average"""
        if len(volume_data) < 2:
            return 1.0
        
        volumes = [d['volume'] for d in volume_data[:-1]]  # Exclude current
        avg_volume = sum(volumes) / len(volumes)
        
        return current_volume / avg_volume if avg_volume > 0 else 1.0
    
    def _determine_momentum(self, change_1m: float, change_5m: float, volatility: float) -> str:
        """Determine momentum indicator based on price changes"""
        if abs(change_1m) < 0.001:  # Very small change
            return "SIDEWAYS"
        elif change_1m > 0.02 and change_5m > 0:  # Strong positive momentum
            return "STRONG_BULLISH"
        elif change_1m > 0 and change_5m > 0:     # Positive momentum
            return "BULLISH"
        elif change_1m < -0.02 and change_5m < 0: # Strong negative momentum
            return "STRONG_BEARISH"
        elif change_1m < 0 and change_5m < 0:     # Negative momentum
            return "BEARISH"
        else:
            return "MIXED"
    
    def _check_alerts(self, symbol: str, metrics: StockMetrics) -> List[str]:
        """Check for alert conditions"""
        alerts = []
        
        # Large price movement alert
        if abs(metrics.price_change_1m) > self.price_change_threshold:
            direction = "UP" if metrics.price_change_1m > 0 else "DOWN"
            alerts.append(f"PRICE_SPIKE_{direction}")
        
        # High volatility alert
        if metrics.volatility_5m > 0.1:  # 10% volatility
            alerts.append("HIGH_VOLATILITY")
        
        # Volume spike alert
        if metrics.volume_avg_ratio > self.volume_spike_threshold:
            alerts.append("VOLUME_SPIKE")
        
        # Strong momentum alert
        if metrics.momentum_indicator in ["STRONG_BULLISH", "STRONG_BEARISH"]:
            alerts.append(f"STRONG_MOMENTUM_{metrics.momentum_indicator}")
        
        return alerts
    
    def publish_metrics(self, metrics: StockMetrics):
        """Publish processed metrics to Kafka"""
        try:
            metrics_dict = {
                'symbol': metrics.symbol,
                'timestamp': metrics.timestamp,
                'current_price': metrics.current_price,
                'price_change_1m': metrics.price_change_1m,
                'price_change_5m': metrics.price_change_5m,
                'volatility_5m': metrics.volatility_5m,
                'volume_avg_ratio': metrics.volume_avg_ratio,
                'momentum_indicator': metrics.momentum_indicator,
                'alert_triggers': metrics.alert_triggers,
                'processing_timestamp': datetime.now().isoformat()
            }
            
            # Publish to processed data topic
            self.producer.send('processed_stock_data', 
                             key=metrics.symbol, 
                             value=metrics_dict)
            
            # Publish alerts to separate topic if any
            if metrics.alert_triggers:
                alert_data = {
                    'symbol': metrics.symbol,
                    'alerts': metrics.alert_triggers,
                    'price': metrics.current_price,
                    'timestamp': metrics.timestamp
                }
                self.producer.send('stock_alerts', 
                                 key=metrics.symbol, 
                                 value=alert_data)
                logger.warning(f"ALERTS for {metrics.symbol}: {metrics.alert_triggers}")
            
        except Exception as e:
            logger.error(f"Error publishing metrics: {e}")
    
    def run(self):
        """Main processing loop"""
        logger.info("Starting real-time stock data processor...")
        
        try:
            for message in self.consumer:
                data = message.value
                
                # Process the message
                metrics = self.process_message(data)
                
                if metrics:
                    # Publish processed metrics
                    self.publish_metrics(metrics)
                
        except KeyboardInterrupt:
            logger.info("Stopping processor...")
        except Exception as e:
            logger.error(f"Error in main loop: {e}")
        finally:
            self.close()
    
    def close(self):
        """Clean up resources"""
        if self.consumer:
            self.consumer.close()
        if self.producer:
            self.producer.close()
        if self.redis_client:
            self.redis_client.close()


if __name__ == "__main__":
    processor = RealTimeStockProcessor()
    processor.run()