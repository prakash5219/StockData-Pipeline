#!/usr/bin/env python3
"""
Standalone script to run the Polygon ETL pipeline without Airflow
This is useful for testing and development
"""

import sys
import os
import pandas as pd
import mysql.connector
from datetime import datetime, timedelta
import logging

# Add include directory to path
sys.path.append(os.path.join(os.path.dirname(__file__), 'include'))

from polygon_utils import PolygonAPIClient, DataProcessor, MySQLLoader

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)

def setup_mysql_connection():
    """Setup MySQL connection"""
    try:
        connection = mysql.connector.connect(
            host='127.0.0.1',  # Use IP address instead of localhost
            port=3306,
            user='root',
            password='',  # No password set during installation
            database='polygon_etl',
            autocommit=True
        )
        return connection
    except mysql.connector.Error as e:
        logging.error(f"Error connecting to MySQL: {e}")
        
        # Try to create database if it doesn't exist
        try:
            temp_conn = mysql.connector.connect(
                host='127.0.0.1',
                port=3306,
                user='root',
                password=''
            )
            cursor = temp_conn.cursor()
            cursor.execute("CREATE DATABASE IF NOT EXISTS polygon_etl")
            cursor.close()
            temp_conn.close()
            
            # Reconnect to the new database
            connection = mysql.connector.connect(
                host='127.0.0.1',
                port=3306,
                user='root',
                password='',
                database='polygon_etl',
                autocommit=True
            )
            return connection
        except Exception as create_error:
            logging.error(f"Error creating database: {create_error}")
            raise

def run_etl_pipeline():
    """Run the complete ETL pipeline"""
    
    # Configuration
    API_KEY = "TqmAzIOSPcyFt9saxJVRArYJOHMQOQfq"  # Your API key
    TICKERS = ["AAPL"]  # Use only one ticker to avoid rate limits
    
    logging.info("Starting Polygon ETL Pipeline...")
    
    try:
        # Step 1: Extract data
        logging.info("Step 1: Extracting data from Polygon API...")
        client = PolygonAPIClient(API_KEY)
        
        # Get data for the last 5 days to ensure we catch a trading day
        to_date = (datetime.now() - timedelta(days=1)).strftime('%Y-%m-%d')
        from_date = (datetime.now() - timedelta(days=7)).strftime('%Y-%m-%d')
        
        all_data = []
        for ticker in TICKERS:
            logging.info(f"Fetching data for {ticker}...")
            try:
                data = client.get_stock_aggregates(
                    ticker=ticker,
                    from_date=from_date,
                    to_date=to_date
                )
                if data and 'results' in data and data['results']:
                    data['ticker'] = ticker
                    all_data.append(data)
                    logging.info(f"Successfully fetched {len(data['results'])} records for {ticker}")
                else:
                    logging.warning(f"No data found for {ticker}")
            except Exception as e:
                logging.error(f"Error fetching data for {ticker}: {e}")
                continue
        
        if not all_data:
            logging.error("No data extracted!")
            return
        
        # Step 2: Transform data
        logging.info("Step 2: Transforming and flattening data...")
        processor = DataProcessor()
        all_dataframes = []
        
        for api_response in all_data:
            df = processor.flatten_stock_data(api_response)
            if not df.empty and processor.validate_data(df):
                all_dataframes.append(df)
        
        if not all_dataframes:
            logging.error("No valid data after transformation!")
            return
        
        # Combine all dataframes
        final_df = pd.concat(all_dataframes, ignore_index=True)
        logging.info(f"Transformed {len(final_df)} rows of data")
        
        # Step 3: Load data to MySQL
        logging.info("Step 3: Loading data to MySQL...")
        connection = setup_mysql_connection()
        
        loader = MySQLLoader()
        loader.load_dataframe_to_mysql(final_df, connection)
        
        # Step 4: Quality check
        logging.info("Step 4: Running quality checks...")
        cursor = connection.cursor()
        cursor.execute("SELECT COUNT(*) FROM polygon_stock_data WHERE DATE(timestamp) = %s", [from_date])
        count = cursor.fetchone()[0]
        
        logging.info(f"Quality check: {count} records loaded for {from_date}")
        
        # Show sample data
        cursor.execute("""
            SELECT ticker, timestamp, close_price, volume 
            FROM polygon_stock_data 
            WHERE DATE(timestamp) = %s 
            ORDER BY ticker, timestamp 
            LIMIT 10
        """, [from_date])
        
        results = cursor.fetchall()
        logging.info("Sample data:")
        for row in results:
            logging.info(f"  {row[0]} | {row[1]} | ${row[2]} | Vol: {row[3]:,}")
        
        cursor.close()
        connection.close()
        
        logging.info("ETL Pipeline completed successfully!")
        
    except Exception as e:
        logging.error(f"Pipeline failed: {e}")
        raise

if __name__ == "__main__":
    run_etl_pipeline()

