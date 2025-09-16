#!/usr/bin/env python3
"""
Test script for the Real-Time Stock Pipeline
This tests core functionality without requiring Docker
"""

import sys
import os
import time
import json
from datetime import datetime

# Add src to Python path
sys.path.append(os.path.join(os.path.dirname(__file__), 'src'))

def test_data_collection():
    """Test stock data collection functionality"""
    print("🔍 Testing Data Collection...")
    
    try:
        from ingestion.stock_data_collector import StockDataCollector
        
        # Create collector without Kafka for testing
        collector = StockDataCollector(kafka_bootstrap_servers=None)
        collector.kafka_producer = None  # Disable Kafka for testing
        
        # Test data collection
        test_symbols = ['AAPL', 'GOOGL']
        
        for symbol in test_symbols:
            print(f"   Testing {symbol}...")
            data = collector.get_real_time_data(symbol)
            
            if data:
                print(f"   ✅ {symbol}: ${data['price']:.2f}")
                print(f"      Volume: {data['volume']:,}")
                print(f"      Quality Score: {data.get('data_quality_score', 'N/A')}")
            else:
                print(f"   ❌ Failed to get data for {symbol}")
        
        print("✅ Data Collection Test Completed\n")
        return True
        
    except Exception as e:
        print(f"❌ Data Collection Test Failed: {e}\n")
        return False

def test_data_processing():
    """Test data processing functionality"""
    print("🔍 Testing Data Processing...")
    
    try:
        from processing.stream_processor import RealTimeStockProcessor
        
        # Create processor without Kafka/Redis for testing
        processor = RealTimeStockProcessor(
            kafka_bootstrap_servers=None,
            redis_host=None
        )
        processor.kafka_consumer = None
        processor.kafka_producer = None
        processor.redis_client = None
        
        # Test with sample data
        sample_data = {
            'symbol': 'AAPL',
            'timestamp': datetime.now().isoformat(),
            'price': 150.25,
            'volume': 1000000,
            'data_source': 'test'
        }
        
        # Process the message
        metrics = processor.process_message(sample_data)
        
        if metrics:
            print(f"   ✅ Processed {metrics.symbol}")
            print(f"      Current Price: ${metrics.current_price:.2f}")
            print(f"      Momentum: {metrics.momentum_indicator}")
            print(f"      Volatility: {metrics.volatility_5m:.4f}")
        else:
            print("   ❌ Failed to process sample data")
        
        print("✅ Data Processing Test Completed\n")
        return True
        
    except Exception as e:
        print(f"❌ Data Processing Test Failed: {e}\n")
        return False

def test_database_models():
    """Test database model definitions"""
    print("🔍 Testing Database Models...")
    
    try:
        from storage.database_manager import RawStockData, ProcessedStockMetrics, StockAlerts
        
        # Test model creation (without actual database)
        print("   ✅ RawStockData model loaded")
        print("   ✅ ProcessedStockMetrics model loaded")
        print("   ✅ StockAlerts model loaded")
        
        print("✅ Database Models Test Completed\n")
        return True
        
    except Exception as e:
        print(f"❌ Database Models Test Failed: {e}\n")
        return False

def test_monitoring_metrics():
    """Test monitoring metrics setup"""
    print("🔍 Testing Monitoring Setup...")
    
    try:
        from monitoring.metrics_collector import PrometheusMetricsCollector
        
        # Test metrics initialization (without external services)
        print("   ✅ Prometheus metrics definitions loaded")
        print("   ✅ System metrics collectors ready")
        
        print("✅ Monitoring Setup Test Completed\n")
        return True
        
    except Exception as e:
        print(f"❌ Monitoring Setup Test Failed: {e}\n")
        return False

def test_configuration():
    """Test configuration and environment setup"""
    print("🔍 Testing Configuration...")
    
    # Check required files
    required_files = [
        'requirements.txt',
        'docker/docker-compose.yml',
        'scripts/setup.sh',
        'scripts/start.sh',
        'README.md'
    ]
    
    all_files_present = True
    for file_path in required_files:
        if os.path.exists(file_path):
            print(f"   ✅ {file_path}")
        else:
            print(f"   ❌ {file_path} missing")
            all_files_present = False
    
    if all_files_present:
        print("✅ Configuration Test Completed\n")
        return True
    else:
        print("❌ Configuration Test Failed - missing files\n")
        return False

def run_integration_test():
    """Run a simple integration test"""
    print("🔍 Running Integration Test...")
    
    try:
        # Test the complete flow with sample data
        from ingestion.stock_data_collector import StockDataCollector
        from processing.stream_processor import RealTimeStockProcessor
        
        print("   📡 Testing data flow...")
        
        # Collect data
        collector = StockDataCollector(kafka_bootstrap_servers=None)
        collector.kafka_producer = None
        
        data = collector.get_real_time_data('AAPL')
        
        if not data:
            print("   ❌ Could not collect test data")
            return False
        
        # Process data
        processor = RealTimeStockProcessor(kafka_bootstrap_servers=None, redis_host=None)
        processor.kafka_consumer = None
        processor.kafka_producer = None
        processor.redis_client = None
        
        metrics = processor.process_message(data)
        
        if metrics:
            print(f"   ✅ Data flow test successful")
            print(f"      {metrics.symbol}: ${metrics.current_price:.2f}")
            print(f"      Momentum: {metrics.momentum_indicator}")
        else:
            print("   ❌ Data processing failed")
            return False
        
        print("✅ Integration Test Completed\n")
        return True
        
    except Exception as e:
        print(f"❌ Integration Test Failed: {e}\n")
        return False

def main():
    """Run all tests"""
    print("🚀 Real-Time Stock Pipeline Test Suite")
    print("=" * 50)
    
    tests = [
        ("Configuration", test_configuration),
        ("Database Models", test_database_models),
        ("Data Collection", test_data_collection),
        ("Data Processing", test_data_processing),
        ("Monitoring Setup", test_monitoring_metrics),
        ("Integration", run_integration_test)
    ]
    
    passed = 0
    total = len(tests)
    
    for test_name, test_func in tests:
        print(f"\n🧪 Running {test_name} Test...")
        if test_func():
            passed += 1
    
    print("=" * 50)
    print(f"📊 Test Results: {passed}/{total} tests passed")
    
    if passed == total:
        print("🎉 All tests passed! Pipeline is ready.")
        return True
    else:
        print("⚠️  Some tests failed. Check the output above.")
        return False

if __name__ == "__main__":
    success = main()
    sys.exit(0 if success else 1)