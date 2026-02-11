#!/usr/bin/env python3
"""
Daily Strategy Performance Calculation Job
Reads HISTORICAL_OHLC → Calculates moving averages & strategy metrics → Writes to STRATEGY_PERFORMANCE
"""

import sys
import snowflake.connector
from datetime import datetime
import pandas as pd

print("=" * 80)
print("Daily Strategy Performance Calculation Job")
print("=" * 80)

try:
    # Connect to Snowflake
    print("\n📖 Connecting to Snowflake...")
    conn = snowflake.connector.connect(
        account="<YOUR_SNOWFLAKE_ACCOUNT>",
        user="<YOUR_SNOWFLAKE_USER>",
        password="<YOUR_SNOWFLAKE_PASSWORD>",
        warehouse="COMPUTE_WH",
        database="DEV_DB",
        schema="PUBLIC"
    )
    
    cursor = conn.cursor()
    
    # Set warehouse
    cursor.execute("USE WAREHOUSE COMPUTE_WH")
    
    # Read HISTORICAL_OHLC
    print("→ Fetching historical OHLC data...")
    cursor.execute("""
        SELECT symbol, date, open, high, low, close, volume
        FROM HISTORICAL_OHLC 
        ORDER BY symbol, date
    """)
    
    rows = cursor.fetchall()
    print(f"✓ Retrieved {len(rows)} OHLC records")
    
    if len(rows) == 0:
        print("⚠️  No historical OHLC data available. Exiting.")
        cursor.close()
        conn.close()
        sys.exit(0)
    
    # Convert to DataFrame
    df = pd.DataFrame(rows, columns=['symbol', 'date', 'open', 'high', 'low', 'close', 'volume'])
    df['close'] = pd.to_numeric(df['close'])
    df['date'] = pd.to_datetime(df['date'])
    
    # Sort by symbol and date
    df = df.sort_values(['symbol', 'date']).reset_index(drop=True)
    print("✓ Data sorted and prepared")
    
    # Calculate moving averages per symbol
    print("→ Calculating moving averages...")
    df['ma_5'] = df.groupby('symbol')['close'].transform(lambda x: x.rolling(window=5, min_periods=1).mean())
    df['ma_20'] = df.groupby('symbol')['close'].transform(lambda x: x.rolling(window=20, min_periods=1).mean())
    df['ma_250'] = df.groupby('symbol')['close'].transform(lambda x: x.rolling(window=250, min_periods=1).mean())
    
    # Generate buy signals: price < MA20 * 0.95
    df['buy_signal'] = (df['close'] < df['ma_20'] * 0.95).astype(int)
    
    # Calculate daily returns
    df['prev_close'] = df.groupby('symbol')['close'].shift(1)
    df['return_pct'] = ((df['close'] - df['prev_close']) / df['prev_close'] * 100).fillna(0)
    
    print("✓ Metrics calculated")
    
    # Calculate strategy performance per symbol
    print("→ Calculating strategy performance...")
    strategy_results = []
    
    for symbol in df['symbol'].unique():
        symbol_df = df[df['symbol'] == symbol].copy()
        
        # Find all buy signals (dips)
        buy_signals = symbol_df[symbol_df['buy_signal'] == 1].copy()
        
        # Get latest price and prices from specific dates
        latest_close = symbol_df.iloc[-1]['close']
        latest_date = symbol_df.iloc[-1]['date']
        
        # Calculate returns at different time horizons
        one_week_ago = latest_date - pd.Timedelta(days=7)
        one_month_ago = latest_date - pd.Timedelta(days=30)
        one_year_ago = latest_date - pd.Timedelta(days=365)
        
        price_1w = symbol_df[symbol_df['date'] <= one_week_ago]['close'].iloc[-1] if len(symbol_df[symbol_df['date'] <= one_week_ago]) > 0 else latest_close
        price_1m = symbol_df[symbol_df['date'] <= one_month_ago]['close'].iloc[-1] if len(symbol_df[symbol_df['date'] <= one_month_ago]) > 0 else latest_close
        price_1y = symbol_df[symbol_df['date'] <= one_year_ago]['close'].iloc[-1] if len(symbol_df[symbol_df['date'] <= one_year_ago]) > 0 else latest_close
        
        return_1w = ((latest_close - price_1w) / price_1w) * 100
        return_1m = ((latest_close - price_1m) / price_1m) * 100
        return_1y = ((latest_close - price_1y) / price_1y) * 100
        
        # Handle symbols with no buy signals
        if len(buy_signals) == 0:
            strategy_results.append({
                'strategy_name': 'MA20_Buy_Every_Dip_1Y',
                'symbol': symbol,
                'total_return_pct': 0.0,
                'max_drawdown': 0.0,
                'sharpe_ratio': 0.0,
                'num_dips_bought': 0,
                'return_1week_pct': return_1w,
                'return_1month_pct': return_1m,
                'return_1year_pct': return_1y,
                'calculation_date': datetime.utcnow()
            })
            continue
        
        # For each buy signal, calculate return to today
        returns_per_buy = []
        for idx, buy_row in buy_signals.iterrows():
            buy_price = buy_row['close']
            # Get price from end of data (most recent price)
            end_price = symbol_df.iloc[-1]['close']
            ret = ((end_price - buy_price) / buy_price) * 100
            returns_per_buy.append(ret)
        
        returns_per_buy = pd.Series(returns_per_buy)
        avg_return = returns_per_buy.mean()
        max_return = returns_per_buy.max()
        min_return = returns_per_buy.min()
        return_std = returns_per_buy.std()
        num_dips = len(returns_per_buy)
        
        # Sharpe ratio (annualized, assuming ~250 trading days per year)
        # Handle NaN std (when only 1 dip exists)
        if pd.notna(return_std) and return_std != 0:
            sharpe_ratio = (avg_return / return_std * (252 ** 0.5))
        else:
            sharpe_ratio = 0.0
        
        strategy_results.append({
            'strategy_name': 'MA20_Buy_Every_Dip_1Y',
            'symbol': symbol,
            'total_return_pct': avg_return,
            'max_drawdown': min_return,
            'sharpe_ratio': sharpe_ratio,
            'num_dips_bought': num_dips,
            'return_1week_pct': return_1w,
            'return_1month_pct': return_1m,
            'return_1year_pct': return_1y,
            'calculation_date': datetime.utcnow()
        })
    
    print(f"✓ Calculated strategy performance for {len(strategy_results)} symbols")
    
    # Insert into STRATEGY_PERFORMANCE
    print("→ Writing strategy performance to Snowflake...")
    insert_strategy_query = """
        INSERT INTO PUBLIC.STRATEGY_PERFORMANCE 
        (strategy_name, symbol, total_return_pct, max_drawdown, sharpe_ratio, num_dips_bought, calculation_date)
        VALUES (%s, %s, %s, %s, %s, %s, %s)
    """
    
    # Use MERGE for stock returns (upsert)
    merge_returns_query = """
        MERGE INTO PUBLIC.STOCK_RETURNS t
        USING (SELECT %s as symbol, %s as return_1week_pct, %s as return_1month_pct, %s as return_1year_pct, %s as calculation_date) s
        ON t.symbol = s.symbol
        WHEN MATCHED THEN
            UPDATE SET 
                return_1week_pct = s.return_1week_pct,
                return_1month_pct = s.return_1month_pct,
                return_1year_pct = s.return_1year_pct,
                calculation_date = s.calculation_date
        WHEN NOT MATCHED THEN
            INSERT (symbol, return_1week_pct, return_1month_pct, return_1year_pct, calculation_date)
            VALUES (s.symbol, s.return_1week_pct, s.return_1month_pct, s.return_1year_pct, s.calculation_date)
    """
    
    rows_inserted = 0
    for strategy in strategy_results:
        # Convert NaN values to None (becomes NULL in SQL) for nullable columns
        total_return = strategy['total_return_pct'] if pd.notna(strategy['total_return_pct']) else None
        max_drawdown = strategy['max_drawdown'] if pd.notna(strategy['max_drawdown']) else None
        return_1w = strategy['return_1week_pct'] if pd.notna(strategy['return_1week_pct']) else None
        return_1m = strategy['return_1month_pct'] if pd.notna(strategy['return_1month_pct']) else None
        return_1y = strategy['return_1year_pct'] if pd.notna(strategy['return_1year_pct']) else None
        
        # sharpe_ratio is guaranteed to be a valid float (never NaN)
        sharpe_ratio = strategy['sharpe_ratio']
        
        # Insert strategy performance
        cursor.execute(insert_strategy_query, (
            strategy['strategy_name'],
            strategy['symbol'],
            round(total_return, 2) if total_return is not None else None,
            round(max_drawdown, 2) if max_drawdown is not None else None,
            round(sharpe_ratio, 4),  # sharpe_ratio is never None
            strategy['num_dips_bought'],
            strategy['calculation_date']
        ))
        
        # Merge/upsert stock returns (one record per symbol)
        cursor.execute(merge_returns_query, (
            strategy['symbol'],
            round(return_1w, 2) if return_1w is not None else None,
            round(return_1m, 2) if return_1m is not None else None,
            round(return_1y, 2) if return_1y is not None else None,
            strategy['calculation_date']
        ))
        rows_inserted += 1
    
    conn.commit()
    cursor.close()
    conn.close()
    
    print(f"✓ Successfully inserted {rows_inserted} strategy records")
    print(f"✓ Successfully updated {rows_inserted} stock return records")
    
    print("\n" + "=" * 80)
    print("✅ STRATEGY PERFORMANCE CALCULATION COMPLETE")
    print("=" * 80)

except Exception as e:
    print(f"\n❌ ERROR: {e}")
    import traceback
    traceback.print_exc()
    sys.exit(1)

