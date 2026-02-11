#!/usr/bin/env python3
"""
Historical Data Preload — Stock Streaming & Backtesting Engine

Fetch 1 year of historical OHLC data from yfinance
Load to Snowflake HISTORICAL_OHLC table

IMPORTANT: 1 Year of trading data = ~250 trading records (M-F, excluding holidays)
Not 365 calendar days!

Time Period Reference:
- 1 Year = 250 trading days
- 1 Month = 20 trading days  
- 1 Week = 5 trading days

Run once on Day 1 before starting live streaming pipeline

Usage:
  python infra/preload_historical_data.py

Requires:
  - yfinance, snowflake-connector-python (install via: pip install -r requirements.txt)
  - Snowflake connection configured in config/config.json
"""

import yfinance as yf
import snowflake.connector
import json
import sys
from datetime import datetime, timedelta
import logging

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

# Stock symbols (NIFTY TOP 10 companies)
STOCK_SYMBOLS = [
    "TCS.NS", "INFY.NS", "RELIANCE.NS", "HDFC.NS", "ICICIBANK.NS",
    "WIPRO.NS", "HDFCBANK.NS", "MARUTI.NS", "LT.NS", "AXISBANK.NS"
]

def load_config():
    """Hardcoded Snowflake credentials"""
    return {
        'snowflake_account': '<YOUR_SNOWFLAKE_ACCOUNT>',
        'snowflake_user': '<YOUR_SNOWFLAKE_USER>',
        'snowflake_password': '<YOUR_SNOWFLAKE_PASSWORD>'
    }

def get_snowflake_connection(config):
    """Create Snowflake connection"""
    try:
        conn = snowflake.connector.connect(
            account=config.get('snowflake_account'),
            user=config.get('snowflake_user'),
            password=config.get('snowflake_password'),
            database='DEV_DB',
            schema='PUBLIC',
            warehouse='COMPUTE_WH'
        )
        logger.info("✅ Connected to Snowflake")
        return conn
    except Exception as e:
        logger.error(f"❌ Failed to connect to Snowflake: {str(e)}")
        sys.exit(1)

def preload_historical_data(conn):
    """Fetch and load 1 year of historical data to Snowflake"""
    cursor = conn.cursor()
    total_records = 0
    
    for symbol in STOCK_SYMBOLS:
        try:
            logger.info(f"🔄 Fetching {symbol} (1 year of daily OHLC)...")
            
            # Fetch data from yfinance
            data = yf.download(symbol, period='1y', progress=False)
            
            if len(data) == 0:
                logger.warning(f"⚠️  No data found for {symbol}")
                continue
            
            # Batch insert into Snowflake
            records_inserted = 0
            for index, row in data.iterrows():
                try:
                    cursor.execute("""
                        INSERT INTO HISTORICAL_OHLC (symbol, date, open, high, low, close, volume)
                        VALUES (%s, %s, %s, %s, %s, %s, %s)
                    """, (
                        symbol,
                        str(index.date()),
                        float(row['Open']),
                        float(row['High']),
                        float(row['Low']),
                        float(row['Close']),
                        int(row['Volume'])
                    ))
                    records_inserted += 1
                except Exception as row_error:
                    logger.error(f"❌ Error inserting {symbol} {index.date()}: {str(row_error)}")
                    continue
            
            conn.commit()
            total_records += records_inserted
            logger.info(f"✅ Loaded {symbol} ({records_inserted} records)")
            
        except Exception as e:
            logger.error(f"❌ Error fetching {symbol}: {str(e)}")
            continue
    
    cursor.close()
    logger.info(f"✅ PRELOAD COMPLETE: Loaded {total_records} records into HISTORICAL_OHLC")
    return total_records

def verify_load(conn):
    """Verify data was loaded"""
    cursor = conn.cursor()
    cursor.execute("SELECT COUNT(*) as row_count, COUNT(DISTINCT symbol) as symbol_count FROM HISTORICAL_OHLC")
    result = cursor.fetchone()
    
    if result:
        logger.info(f"📊 Verification: {result[0]} total records, {result[1]} unique symbols")
    
    cursor.close()

def main():
    """Main execution"""
    logger.info("🚀 Historical Data Preload — Starting")
    print("🚀 Historical Data Preload — Starting")
    
    # Load configuration
    config = load_config()
    logger.info(f"📋 Loaded config for account: {config.get('snowflake_account')}")
    print(f"📋 Loaded config for account: {config.get('snowflake_account')}")
    
    # Connect to Snowflake
    conn = get_snowflake_connection(config)
    
    try:
        # Preload historical data
        count = preload_historical_data(conn)
        print(f"✅ Inserted {count} total records")
        
        # Verify load
        verify_load(conn)
        
        logger.info("✅ All done! Ready for Phase 2 (Streaming) and Phase 3 (PySpark)")
        print("✅ All done!")
        
    except Exception as e:
        logger.error(f"❌ Unexpected error: {str(e)}")
        print(f"❌ Unexpected error: {str(e)}")
    finally:
        if conn:
            conn.close()

if __name__ == "__main__":
    main()
