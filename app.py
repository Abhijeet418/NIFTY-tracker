"""
NIFTY Portfolio Tracker — Streamlit Dashboard
Displays: Live prices (RAW_STOCK_TICKS) + Strategy performance (STRATEGY_PERFORMANCE)

Run:
  streamlit run dashboard/app.py
"""

import streamlit as st
import pandas as pd
import snowflake.connector
from datetime import datetime
import plotly.graph_objects as go

st.set_page_config(page_title="NIFTY Portfolio Tracker", page_icon="📊", layout="wide")

def get_snowflake_connection():
    return snowflake.connector.connect(
        account='<YOUR_SNOWFLAKE_ACCOUNT>',
        user='<YOUR_SNOWFLAKE_USER>',
        password='<YOUR_SNOWFLAKE_PASSWORD>',
        database='DEV_DB',
        schema='PUBLIC',
        warehouse='COMPUTE_WH'
    )

@st.cache_data(ttl=30)
def fetch_live_prices():
    """Fetch latest price for each stock from RAW_STOCK_TICKS"""
    try:
        conn = get_snowflake_connection()
        query = """
        SELECT symbol, price, volume, event_timestamp, ingest_timestamp
        FROM PUBLIC.RAW_STOCK_TICKS
        WHERE (symbol, event_timestamp) IN (
            SELECT symbol, MAX(event_timestamp)
            FROM PUBLIC.RAW_STOCK_TICKS
            GROUP BY symbol
        )
        ORDER BY symbol
        """
        df = pd.read_sql(query, conn)
        conn.close()
        df.columns = df.columns.str.lower()
        return df
    except Exception as e:
        st.error(f"Error fetching live prices: {e}")
        return pd.DataFrame()

@st.cache_data(ttl=300)
def fetch_strategy_performance():
    """Fetch latest strategy performance from STRATEGY_PERFORMANCE"""
    try:
        conn = get_snowflake_connection()
        query = """
        SELECT strategy_name, symbol, total_return_pct, max_drawdown, 
               sharpe_ratio, num_dips_bought, calculation_date
        FROM PUBLIC.STRATEGY_PERFORMANCE
        WHERE (symbol, calculation_date) IN (
            SELECT symbol, MAX(calculation_date)
            FROM PUBLIC.STRATEGY_PERFORMANCE
            GROUP BY symbol
        )
        ORDER BY symbol
        """
        df = pd.read_sql(query, conn)
        conn.close()
        df.columns = df.columns.str.lower()
        return df
    except Exception as e:
        st.error(f"Error fetching strategy performance: {e}")
        return pd.DataFrame()

@st.cache_data(ttl=60)
def fetch_stock_returns():
    """Fetch latest 1-week, 1-month, 1-year returns from STOCK_RETURNS"""
    try:
        conn = get_snowflake_connection()
        query = """
        SELECT symbol, return_1week_pct, return_1month_pct, return_1year_pct, calculation_date
        FROM PUBLIC.STOCK_RETURNS
        ORDER BY symbol
        """
        df = pd.read_sql(query, conn)
        conn.close()
        df.columns = df.columns.str.lower()
        return df
    except Exception as e:
        st.error(f"Error fetching stock returns: {e}")
        return pd.DataFrame()

@st.cache_data(ttl=60)
def fetch_price_history(symbol, limit=100):
    """Fetch recent price history for a stock"""
    try:
        conn = get_snowflake_connection()
        query = f"""
        SELECT price, event_timestamp, volume
        FROM PUBLIC.RAW_STOCK_TICKS
        WHERE symbol = '{symbol}'
        ORDER BY event_timestamp DESC
        LIMIT {limit}
        """
        df = pd.read_sql(query, conn)
        conn.close()
        df.columns = df.columns.str.lower()
        return df.sort_values('event_timestamp')
    except Exception as e:
        st.error(f"Error fetching price history: {e}")
        return pd.DataFrame()

# ============================================================================
# Main Dashboard
# ============================================================================

st.title("📊 NIFTY Portfolio Tracker")

# Fetch all data
live_prices = fetch_live_prices()
strategy_perf = fetch_strategy_performance()
stock_returns = fetch_stock_returns()

# Check if we have data
if live_prices.empty:
    st.warning("⚠️ No live data available. Ensure producer and consumer jobs are running.")
    st.info("Debug: Check if RAW_STOCK_TICKS table has data in Snowflake.")
    st.stop()

# ============================================================================
# SECTION 1: LIVE MARKET PULSE
# ============================================================================

st.subheader("🟢 Live Market Pulse")
st.write("Real-time stock prices updated every 1-2 minutes")

live_display = live_prices[['symbol', 'price', 'volume', 'event_timestamp']].copy()
live_display.columns = ['Symbol', 'Price (₹)', 'Volume', 'Updated']
live_display['Price (₹)'] = live_display['Price (₹)'].apply(lambda x: f"₹{x:.2f}")
live_display['Volume'] = live_display['Volume'].apply(lambda x: f"{int(x):,}")
live_display['Updated'] = pd.to_datetime(live_display['Updated']).dt.strftime('%H:%M:%S')

st.dataframe(live_display, use_container_width=True)

st.divider()

# ============================================================================
# SECTION 2: STOCK DETAILS & PRICE CHART
# ============================================================================

st.subheader("📈 Stock Details & Chart")

symbols = live_prices['symbol'].unique().tolist()
selected_symbol = st.selectbox("Select stock:", symbols, key="stock_selector")

if selected_symbol:
    # Current metrics
    stock_data = live_prices[live_prices['symbol'] == selected_symbol]
    if not stock_data.empty:
        stock_data = stock_data.iloc[0]
        
        col1, col2, col3 = st.columns(3)
        with col1:
            st.metric("Price", f"₹{stock_data['price']:.2f}")
        with col2:
            st.metric("Volume", f"{int(stock_data['volume']):,}")
        with col3:
            updated_time = pd.to_datetime(stock_data['event_timestamp']).strftime('%H:%M:%S')
            st.metric("Last Update", updated_time)
    
    # Price chart
    price_history = fetch_price_history(selected_symbol, limit=50)
    if not price_history.empty:
        fig = go.Figure()
        fig.add_trace(go.Scatter(
            x=price_history['event_timestamp'],
            y=price_history['price'],
            mode='lines+markers',
            name='Price',
            line=dict(color='steelblue', width=2)
        ))
        fig.update_layout(
            title=f"{selected_symbol} - Price History (Last 50 ticks)",
            yaxis_title="Price (₹)",
            xaxis_title="Time",
            height=400,
            hovermode='x unified',
            template='plotly_white'
        )
        st.plotly_chart(fig, use_container_width=True)

st.divider()

# ============================================================================
# SECTION 3: TIME-PERIOD RETURNS
# ============================================================================

st.subheader("📊 Time-Period Returns")

if stock_returns.empty:
    st.info("No return data yet. Volatility job runs daily after market close.")
else:
    returns_display = stock_returns[['symbol', 'return_1week_pct', 'return_1month_pct', 'return_1year_pct']].copy()
    returns_display.columns = ['Symbol', '1W %', '1M %', '1Y %']
    returns_display['1W %'] = returns_display['1W %'].apply(lambda x: f"{x:.2f}%" if pd.notna(x) else "N/A")
    returns_display['1M %'] = returns_display['1M %'].apply(lambda x: f"{x:.2f}%" if pd.notna(x) else "N/A")
    returns_display['1Y %'] = returns_display['1Y %'].apply(lambda x: f"{x:.2f}%" if pd.notna(x) else "N/A")
    
    st.dataframe(returns_display, use_container_width=True)
    
    # Show selected stock returns
    stock_ret = stock_returns[stock_returns['symbol'] == selected_symbol]
    if not stock_ret.empty:
        stock_ret = stock_ret.iloc[0]
        col1, col2, col3 = st.columns(3)
        with col1:
            ret_1w = stock_ret['return_1week_pct']
            st.metric("1-Week Return", f"{ret_1w:.2f}%" if pd.notna(ret_1w) else "N/A")
        with col2:
            ret_1m = stock_ret['return_1month_pct']
            st.metric("1-Month Return", f"{ret_1m:.2f}%" if pd.notna(ret_1m) else "N/A")
        with col3:
            ret_1y = stock_ret['return_1year_pct']
            st.metric("1-Year Return", f"{ret_1y:.2f}%" if pd.notna(ret_1y) else "N/A")

st.divider()

# ============================================================================
# SECTION 4: STRATEGY PERFORMANCE
# ============================================================================

st.subheader("🎯 Strategy Performance (MA20 Dip Backtest)")

if strategy_perf.empty:
    st.info("No strategy results yet. Volatility job runs daily after market close.")
else:
    strategy_display = strategy_perf[['symbol', 'total_return_pct', 'max_drawdown', 'sharpe_ratio', 'num_dips_bought']].copy()
    strategy_display.columns = ['Symbol', 'Avg Return %', 'Max Drawdown %', 'Sharpe', 'Dips']
    strategy_display['Avg Return %'] = strategy_display['Avg Return %'].apply(lambda x: f"{x:.2f}%")
    strategy_display['Max Drawdown %'] = strategy_display['Max Drawdown %'].apply(lambda x: f"{x:.2f}%")
    strategy_display['Sharpe'] = strategy_display['Sharpe'].apply(lambda x: f"{x:.4f}")
    
    st.dataframe(strategy_display, use_container_width=True)
    
    # Show selected stock strategy
    stock_strat = strategy_perf[strategy_perf['symbol'] == selected_symbol]
    if not stock_strat.empty:
        stock_strat = stock_strat.iloc[0]
        col1, col2, col3, col4 = st.columns(4)
        with col1:
            st.metric("Return", f"{stock_strat['total_return_pct']:.2f}%")
        with col2:
            st.metric("Drawdown", f"{stock_strat['max_drawdown']:.2f}%")
        with col3:
            st.metric("Sharpe", f"{stock_strat['sharpe_ratio']:.4f}")
        with col4:
            st.metric("Signals", int(stock_strat['num_dips_bought']))