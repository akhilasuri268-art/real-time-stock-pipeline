import streamlit as st
import pandas as pd
import plotly.graph_objects as go
import plotly.express as px
from plotly.subplots import make_subplots
import redis
import json
from datetime import datetime, timedelta
from sqlalchemy import create_engine, text
import time
import os
from dotenv import load_dotenv

load_dotenv()

# Page configuration
st.set_page_config(
    page_title="Real-Time Stock Analytics",
    page_icon="📈",
    layout="wide",
    initial_sidebar_state="expanded"
)

@st.cache_resource
def init_connections():
    """Initialize database and Redis connections"""
    
    # Database connection
    db_url = os.getenv('DATABASE_URL', 
        'postgresql://stock_user:stock_password@localhost:5432/stock_pipeline')
    engine = create_engine(db_url)
    
    # Redis connection
    redis_host = os.getenv('REDIS_HOST', 'localhost')
    redis_port = int(os.getenv('REDIS_PORT', 6379))
    redis_client = redis.Redis(host=redis_host, port=redis_port, decode_responses=True)
    
    return engine, redis_client

@st.cache_data(ttl=30)  # Cache for 30 seconds
def load_stock_data(engine, symbols, hours=24):
    """Load stock data from database"""
    
    symbols_str = "', '".join(symbols)
    query = f"""
    SELECT 
        symbol,
        timestamp,
        current_price,
        price_change_1m,
        price_change_5m,
        volatility_5m,
        volume_avg_ratio,
        momentum_indicator
    FROM processed_stock_metrics 
    WHERE symbol IN ('{symbols_str}')
    AND timestamp >= NOW() - INTERVAL '{hours} hours'
    ORDER BY timestamp DESC
    """
    
    return pd.read_sql(query, engine)

@st.cache_data(ttl=10)  # Cache for 10 seconds
def load_latest_prices(redis_client, symbols):
    """Load latest prices from Redis cache"""
    latest_data = {}
    
    for symbol in symbols:
        try:
            key = f"stock:latest:{symbol}"
            data_str = redis_client.get(key)
            if data_str:
                data = json.loads(data_str)
                latest_data[symbol] = data
        except Exception as e:
            st.error(f"Error loading data for {symbol}: {e}")
    
    return latest_data

@st.cache_data(ttl=60)  # Cache for 1 minute
def load_alerts(engine, hours=24):
    """Load recent alerts"""
    
    query = f"""
    SELECT 
        symbol,
        alert_type,
        price_at_alert,
        timestamp,
        is_resolved
    FROM stock_alerts 
    WHERE timestamp >= NOW() - INTERVAL '{hours} hours'
    ORDER BY timestamp DESC
    LIMIT 50
    """
    
    return pd.read_sql(query, engine)

def create_price_chart(df, symbol):
    """Create interactive price chart"""
    
    symbol_data = df[df['symbol'] == symbol].sort_values('timestamp')
    
    if symbol_data.empty:
        return None
    
    fig = make_subplots(
        rows=2, cols=1,
        subplot_titles=(f'{symbol} Price Movement', 'Price Change %'),
        vertical_spacing=0.1,
        row_heights=[0.7, 0.3]
    )
    
    # Price line chart
    fig.add_trace(
        go.Scatter(
            x=symbol_data['timestamp'],
            y=symbol_data['current_price'],
            name='Price',
            line=dict(color='#1f77b4', width=2),
            hovertemplate='Price: $%{y:.2f}<br>Time: %{x}<extra></extra>'
        ),
        row=1, col=1
    )
    
    # Price change chart
    fig.add_trace(
        go.Scatter(
            x=symbol_data['timestamp'],
            y=symbol_data['price_change_1m'] * 100,
            name='1m Change %',
            line=dict(color='#ff7f0e', width=1),
            hovertemplate='Change: %{y:.2f}%<br>Time: %{x}<extra></extra>'
        ),
        row=2, col=1
    )
    
    fig.update_layout(
        height=400,
        showlegend=True,
        xaxis2_title="Time",
        yaxis_title="Price ($)",
        yaxis2_title="Change (%)"
    )
    
    return fig

def create_volatility_chart(df):
    """Create volatility comparison chart"""
    
    latest_volatility = df.groupby('symbol')['volatility_5m'].last().reset_index()
    latest_volatility = latest_volatility.sort_values('volatility_5m', ascending=True)
    
    fig = px.bar(
        latest_volatility,
        x='symbol',
        y='volatility_5m',
        title='Current 5-Minute Volatility by Symbol',
        color='volatility_5m',
        color_continuous_scale='Reds'
    )
    
    fig.update_layout(height=300)
    return fig

def create_momentum_distribution(df):
    """Create momentum indicator distribution"""
    
    latest_momentum = df.groupby('symbol')['momentum_indicator'].last().reset_index()
    momentum_counts = latest_momentum['momentum_indicator'].value_counts()
    
    fig = px.pie(
        values=momentum_counts.values,
        names=momentum_counts.index,
        title='Current Momentum Distribution'
    )
    
    fig.update_layout(height=300)
    return fig

def main():
    """Main dashboard function"""
    
    # Initialize connections
    try:
        engine, redis_client = init_connections()
    except Exception as e:
        st.error(f"Failed to connect to services: {e}")
        st.stop()
    
    # Dashboard title
    st.title("📈 Real-Time Stock Analytics Dashboard")
    st.markdown("---")
    
    # Sidebar configuration
    st.sidebar.header("Configuration")
    
    # Symbol selection
    available_symbols = ['AAPL', 'GOOGL', 'MSFT', 'AMZN', 'TSLA', 'NVDA', 'META']
    selected_symbols = st.sidebar.multiselect(
        "Select Symbols",
        available_symbols,
        default=['AAPL', 'GOOGL', 'MSFT']
    )
    
    # Time range selection
    time_range = st.sidebar.selectbox(
        "Time Range",
        ["1 Hour", "6 Hours", "24 Hours", "7 Days"],
        index=2
    )
    
    hours_map = {"1 Hour": 1, "6 Hours": 6, "24 Hours": 24, "7 Days": 168}
    selected_hours = hours_map[time_range]
    
    # Auto-refresh toggle
    auto_refresh = st.sidebar.checkbox("Auto Refresh (30s)", value=True)
    
    if not selected_symbols:
        st.warning("Please select at least one symbol from the sidebar.")
        st.stop()
    
    # Load data
    with st.spinner("Loading data..."):
        df = load_stock_data(engine, selected_symbols, selected_hours)
        latest_prices = load_latest_prices(redis_client, selected_symbols)
        alerts_df = load_alerts(engine, selected_hours)
    
    if df.empty:
        st.warning("No data available for selected symbols and time range.")
        st.stop()
    
    # Current prices section
    st.subheader("📊 Current Prices")
    
    cols = st.columns(len(selected_symbols))
    for i, symbol in enumerate(selected_symbols):
        with cols[i]:
            if symbol in latest_prices:
                data = latest_prices[symbol]
                price = data.get('price', 0)
                
                # Get latest change from database
                symbol_latest = df[df['symbol'] == symbol].iloc[0] if not df[df['symbol'] == symbol].empty else None
                change_1m = symbol_latest['price_change_1m'] * 100 if symbol_latest is not None else 0
                
                # Color based on change
                color = "green" if change_1m >= 0 else "red"
                arrow = "↗️" if change_1m >= 0 else "↘️"
                
                st.metric(
                    label=f"{symbol} {arrow}",
                    value=f"${price:.2f}",
                    delta=f"{change_1m:.2f}%"
                )
            else:
                st.metric(
                    label=symbol,
                    value="No data",
                    delta=None
                )
    
    st.markdown("---")
    
    # Charts section
    col1, col2 = st.columns([2, 1])
    
    with col1:
        st.subheader("📈 Price Charts")
        
        # Create tabs for each symbol
        if len(selected_symbols) > 1:
            tabs = st.tabs(selected_symbols)
            for i, symbol in enumerate(selected_symbols):
                with tabs[i]:
                    chart = create_price_chart(df, symbol)
                    if chart:
                        st.plotly_chart(chart, use_container_width=True)
                    else:
                        st.info(f"No data available for {symbol}")
        else:
            symbol = selected_symbols[0]
            chart = create_price_chart(df, symbol)
            if chart:
                st.plotly_chart(chart, use_container_width=True)
            else:
                st.info(f"No data available for {symbol}")
    
    with col2:
        st.subheader("📊 Analytics")
        
        # Volatility chart
        volatility_chart = create_volatility_chart(df)
        st.plotly_chart(volatility_chart, use_container_width=True)
        
        # Momentum distribution
        momentum_chart = create_momentum_distribution(df)
        st.plotly_chart(momentum_chart, use_container_width=True)
    
    st.markdown("---")
    
    # Alerts section
    st.subheader("🚨 Recent Alerts")
    
    if not alerts_df.empty:
        # Filter alerts for selected symbols
        filtered_alerts = alerts_df[alerts_df['symbol'].isin(selected_symbols)]
        
        if not filtered_alerts.empty:
            # Style the alerts table
            def style_alert_type(val):
                color_map = {
                    'PRICE_SPIKE_UP': 'background-color: #d4edda; color: #155724',
                    'PRICE_SPIKE_DOWN': 'background-color: #f8d7da; color: #721c24',
                    'HIGH_VOLATILITY': 'background-color: #fff3cd; color: #856404',
                    'VOLUME_SPIKE': 'background-color: #d1ecf1; color: #0c5460'
                }
                return color_map.get(val, '')
            
            styled_alerts = filtered_alerts.style.applymap(
                style_alert_type, subset=['alert_type']
            )
            
            st.dataframe(
                styled_alerts,
                use_container_width=True,
                hide_index=True
            )
        else:
            st.info("No alerts for selected symbols in the specified time range.")
    else:
        st.info("No alerts found in the specified time range.")
    
    # Data quality section
    st.markdown("---")
    st.subheader("🔍 Data Quality")
    
    col1, col2, col3 = st.columns(3)
    
    with col1:
        # Calculate data freshness
        latest_timestamp = df['timestamp'].max()
        freshness_minutes = (datetime.now() - latest_timestamp).total_seconds() / 60
        st.metric("Data Freshness", f"{freshness_minutes:.1f} min ago")
    
    with col2:
        # Count total records
        total_records = len(df)
        st.metric("Total Records", f"{total_records:,}")
    
    with col3:
        # Count symbols with data
        symbols_with_data = df['symbol'].nunique()
        st.metric("Active Symbols", symbols_with_data)
    
    # Auto-refresh
    if auto_refresh:
        time.sleep(30)
        st.experimental_rerun()

if __name__ == "__main__":
    main()