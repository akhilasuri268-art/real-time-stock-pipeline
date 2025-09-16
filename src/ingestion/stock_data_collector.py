import yfinance as yf
import requests
import json
import time
import logging
from datetime import datetime, timedelta
from typing import Dict, List, Optional
import pandas as pd
from kafka import KafkaProducer
import os
from dotenv import load_dotenv

load_dotenv()

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class StockDataCollector:
    """Real-time stock data collector using multiple APIs"""
    
    def __init__(self, kafka_bootstrap_servers: str = 'localhost:9092'):
        self.kafka_producer = KafkaProducer(
            bootstrap_servers=[kafka_bootstrap_servers],
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            key_serializer=lambda k: k.encode('utf-8') if k else None
        )
        self.alpha_vantage_key = os.getenv('ALPHA_VANTAGE_API_KEY')
        
    def get_real_time_data(self, symbol: str) -> Optional[Dict]:
        """Get real-time stock data using yfinance"""
        try:
            ticker = yf.Ticker(symbol)
            
            # Get current price and basic info
            info = ticker.info
            hist = ticker.history(period="1d", interval="1m")
            
            if hist.empty:
                logger.warning(f"No data available for {symbol}")
                return None
            
            latest = hist.iloc[-1]
            
            stock_data = {
                'symbol': symbol,
                'timestamp': datetime.now().isoformat(),
                'price': float(latest['Close']),
                'open': float(latest['Open']),
                'high': float(latest['High']),
                'low': float(latest['Low']),
                'volume': int(latest['Volume']),
                'market_cap': info.get('marketCap'),
                'pe_ratio': info.get('trailingPE'),
                'data_source': 'yfinance'
            }
            
            logger.info(f"Collected data for {symbol}: ${stock_data['price']}")
            return stock_data
            
        except Exception as e:
            logger.error(f"Error collecting data for {symbol}: {e}")
            return None
    
    def get_alpha_vantage_data(self, symbol: str) -> Optional[Dict]:
        """Get stock data from Alpha Vantage API"""
        if not self.alpha_vantage_key:
            logger.warning("Alpha Vantage API key not provided")
            return None
            
        try:
            url = f"https://www.alphavantage.co/query"
            params = {
                'function': 'GLOBAL_QUOTE',
                'symbol': symbol,
                'apikey': self.alpha_vantage_key
            }
            
            response = requests.get(url, params=params, timeout=10)
            response.raise_for_status()
            
            data = response.json()
            
            if 'Global Quote' not in data:
                logger.warning(f"No quote data for {symbol} from Alpha Vantage")
                return None
            
            quote = data['Global Quote']
            
            stock_data = {
                'symbol': symbol,
                'timestamp': datetime.now().isoformat(),
                'price': float(quote['05. price']),
                'open': float(quote['02. open']),
                'high': float(quote['03. high']),
                'low': float(quote['04. low']),
                'volume': int(quote['06. volume']),
                'change_percent': quote['10. change percent'].rstrip('%'),
                'data_source': 'alpha_vantage'
            }
            
            return stock_data
            
        except Exception as e:
            logger.error(f"Error getting Alpha Vantage data for {symbol}: {e}")
            return None
    
    def publish_to_kafka(self, data: Dict, topic: str = 'stock_data'):
        """Publish stock data to Kafka topic"""
        try:
            future = self.kafka_producer.send(
                topic, 
                key=data['symbol'],
                value=data
            )
            future.get(timeout=10)
            logger.info(f"Published {data['symbol']} data to Kafka topic: {topic}")
            
        except Exception as e:
            logger.error(f"Error publishing to Kafka: {e}")
    
    def collect_and_stream(self, symbols: List[str], interval: int = 60):
        """Continuously collect and stream stock data"""
        logger.info(f"Starting real-time collection for symbols: {symbols}")
        logger.info(f"Collection interval: {interval} seconds")
        
        while True:
            try:
                for symbol in symbols:
                    # Try yfinance first (free and reliable)
                    data = self.get_real_time_data(symbol)
                    
                    # Fallback to Alpha Vantage if needed
                    if not data and self.alpha_vantage_key:
                        data = self.get_alpha_vantage_data(symbol)
                    
                    if data:
                        # Add data quality metadata
                        data['collection_timestamp'] = datetime.now().isoformat()
                        data['data_quality_score'] = self._calculate_quality_score(data)
                        
                        # Publish to Kafka
                        self.publish_to_kafka(data)
                    
                    # Small delay between symbols to avoid rate limiting
                    time.sleep(1)
                
                logger.info(f"Completed collection cycle. Waiting {interval} seconds...")
                time.sleep(interval)
                
            except KeyboardInterrupt:
                logger.info("Stopping data collection...")
                break
            except Exception as e:
                logger.error(f"Error in collection cycle: {e}")
                time.sleep(10)  # Wait before retrying
    
    def _calculate_quality_score(self, data: Dict) -> float:
        """Calculate data quality score based on completeness and validity"""
        score = 1.0
        
        # Check for missing required fields
        required_fields = ['symbol', 'price', 'volume']
        for field in required_fields:
            if not data.get(field):
                score -= 0.3
        
        # Check for reasonable values
        if data.get('price', 0) <= 0:
            score -= 0.2
        if data.get('volume', 0) < 0:
            score -= 0.2
        
        # Check timestamp freshness (within last 5 minutes)
        try:
            timestamp = datetime.fromisoformat(data['timestamp'].replace('Z', '+00:00'))
            if datetime.now() - timestamp.replace(tzinfo=None) > timedelta(minutes=5):
                score -= 0.1
        except:
            score -= 0.2
        
        return max(0.0, score)
    
    def close(self):
        """Close Kafka producer connection"""
        if self.kafka_producer:
            self.kafka_producer.close()


if __name__ == "__main__":
    # Example usage
    collector = StockDataCollector()
    
    # Major tech stocks for demonstration
    symbols = ['AAPL', 'GOOGL', 'MSFT', 'AMZN', 'TSLA']
    
    try:
        collector.collect_and_stream(symbols, interval=30)
    finally:
        collector.close()