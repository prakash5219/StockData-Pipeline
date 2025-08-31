"""
Utility functions for Polygon API ETL pipeline
"""
import requests
import pandas as pd
import json
from typing import Dict, List, Any
import logging
from datetime import datetime, timedelta


class PolygonAPIClient:
    """Client for interacting with Polygon.io API"""
    
    def __init__(self, api_key: str, base_url: str = "https://api.polygon.io"):
        self.api_key = api_key
        self.base_url = base_url
        self.session = requests.Session()
        
    def get_stock_aggregates(self, ticker: str, multiplier: int = 1, 
                           timespan: str = "day", from_date: str = None, 
                           to_date: str = None) -> Dict[str, Any]:
        """
        Get aggregated bars for a stock over a given date range
        
        Args:
            ticker: Stock ticker symbol
            multiplier: Size of the timespan multiplier
            timespan: Size of the time window (minute, hour, day, week, month, quarter, year)
            from_date: The beginning of the aggregate time window (YYYY-MM-DD)
            to_date: The end of the aggregate time window (YYYY-MM-DD)
        """
        if not from_date:
            from_date = (datetime.now() - timedelta(days=7)).strftime("%Y-%m-%d")
        if not to_date:
            to_date = datetime.now().strftime("%Y-%m-%d")
            
        endpoint = f"/v2/aggs/ticker/{ticker}/range/{multiplier}/{timespan}/{from_date}/{to_date}"
        url = f"{self.base_url}{endpoint}"
        
        params = {
            "apikey": self.api_key,
            "adjusted": "true",
            "sort": "asc",
            "limit": 50000
        }
        
        response = self.session.get(url, params=params)
        response.raise_for_status()
        
        return response.json()
    
    def get_market_status(self) -> Dict[str, Any]:
        """Get current market status"""
        endpoint = "/v1/marketstatus/now"
        url = f"{self.base_url}{endpoint}"
        
        params = {"apikey": self.api_key}
        response = self.session.get(url, params=params)
        response.raise_for_status()
        
        return response.json()


class DataProcessor:
    """Handles data flattening and transformation"""
    
    @staticmethod
    def flatten_stock_data(api_response: Dict[str, Any]) -> pd.DataFrame:
        """
        Flatten Polygon API stock data response into a pandas DataFrame
        
        Args:
            api_response: Raw API response from Polygon
            
        Returns:
            Flattened pandas DataFrame
        """
        if "results" not in api_response:
            logging.warning("No results found in API response")
            return pd.DataFrame()
        
        results = api_response["results"]
        
        # Create base DataFrame from results
        df = pd.DataFrame(results)
        
        # Add metadata from API response
        if "ticker" in api_response:
            df["ticker"] = api_response["ticker"]
        if "queryCount" in api_response:
            df["query_count"] = api_response["queryCount"]
        if "resultsCount" in api_response:
            df["results_count"] = api_response["resultsCount"]
        if "status" in api_response:
            df["api_status"] = api_response["status"]
            
        # Convert timestamp to datetime
        if "t" in df.columns:
            df["timestamp"] = pd.to_datetime(df["t"], unit="ms")
            
        # Rename columns for clarity
        column_mapping = {
            "v": "volume",
            "vw": "volume_weighted_avg_price", 
            "o": "open_price",
            "c": "close_price",
            "h": "high_price",
            "l": "low_price",
            "n": "number_of_transactions"
        }
        
        df = df.rename(columns=column_mapping)
        
        # Add computed columns
        df["price_change"] = df["close_price"] - df["open_price"]
        df["price_change_percent"] = (df["price_change"] / df["open_price"]) * 100
        df["high_low_spread"] = df["high_price"] - df["low_price"]
        
        # Add ETL metadata
        df["etl_timestamp"] = datetime.now()
        df["data_source"] = "polygon_api"
        
        return df
    
    @staticmethod
    def validate_data(df: pd.DataFrame) -> bool:
        """
        Validate the processed DataFrame
        
        Args:
            df: Processed DataFrame
            
        Returns:
            True if data is valid, False otherwise
        """
        if df.empty:
            logging.error("DataFrame is empty")
            return False
            
        required_columns = ["ticker", "timestamp", "close_price", "volume"]
        missing_columns = [col for col in required_columns if col not in df.columns]
        
        if missing_columns:
            logging.error(f"Missing required columns: {missing_columns}")
            return False
            
        # Check for null values in critical columns
        if df[required_columns].isnull().any().any():
            logging.error("Found null values in required columns")
            return False
            
        return True


class MySQLLoader:
    """Handles loading data into MySQL database"""
    
    @staticmethod
    def create_table_if_not_exists(connection, table_name: str = "polygon_stock_data"):
        """Create MySQL table if it doesn't exist"""
        create_table_sql = f"""
        CREATE TABLE IF NOT EXISTS {table_name} (
            id BIGINT AUTO_INCREMENT PRIMARY KEY,
            ticker VARCHAR(10) NOT NULL,
            timestamp DATETIME NOT NULL,
            open_price DECIMAL(15,4),
            close_price DECIMAL(15,4) NOT NULL,
            high_price DECIMAL(15,4),
            low_price DECIMAL(15,4),
            volume BIGINT,
            volume_weighted_avg_price DECIMAL(15,4),
            number_of_transactions INT,
            price_change DECIMAL(15,4),
            price_change_percent DECIMAL(8,4),
            high_low_spread DECIMAL(15,4),
            query_count INT,
            results_count INT,
            api_status VARCHAR(20),
            etl_timestamp DATETIME,
            data_source VARCHAR(50),
            INDEX idx_ticker_timestamp (ticker, timestamp),
            INDEX idx_timestamp (timestamp)
        ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
        """
        
        cursor = connection.cursor()
        cursor.execute(create_table_sql)
        connection.commit()
        cursor.close()
    
    @staticmethod
    def load_dataframe_to_mysql(df: pd.DataFrame, connection, table_name: str = "polygon_stock_data"):
        """
        Load DataFrame into MySQL table
        
        Args:
            df: DataFrame to load
            connection: MySQL connection object
            table_name: Target table name
        """
        if df.empty:
            logging.warning("DataFrame is empty, nothing to load")
            return
            
        # Prepare DataFrame for MySQL
        df_mysql = df.copy()
        
        # Handle NaN values
        df_mysql = df_mysql.where(pd.notnull(df_mysql), None)
        
        # Convert datetime columns
        datetime_columns = ["timestamp", "etl_timestamp"]
        for col in datetime_columns:
            if col in df_mysql.columns:
                df_mysql[col] = pd.to_datetime(df_mysql[col]).dt.strftime('%Y-%m-%d %H:%M:%S')
        
        # Create table if not exists
        MySQLLoader.create_table_if_not_exists(connection, table_name)
        
        # Insert data
        cursor = connection.cursor()
        
        # Filter out columns that don't match the table schema
        expected_columns = [
            'ticker', 'timestamp', 'open_price', 'close_price', 'high_price', 
            'low_price', 'volume', 'volume_weighted_avg_price', 'number_of_transactions',
            'price_change', 'price_change_percent', 'high_low_spread', 'query_count',
            'results_count', 'api_status', 'etl_timestamp', 'data_source'
        ]
        
        # Keep only columns that exist in both DataFrame and expected schema
        columns = [col for col in expected_columns if col in df_mysql.columns]
        df_mysql = df_mysql[columns]
        
        placeholders = ", ".join(["%s"] * len(columns))
        column_names = ", ".join(columns)
        
        insert_sql = f"INSERT INTO {table_name} ({column_names}) VALUES ({placeholders})"
        
        # Convert DataFrame to list of tuples
        data_tuples = [tuple(row) for row in df_mysql.values]
        
        try:
            cursor.executemany(insert_sql, data_tuples)
            connection.commit()
            logging.info(f"Successfully inserted {len(data_tuples)} rows into {table_name}")
        except Exception as e:
            connection.rollback()
            logging.error(f"Error inserting data: {str(e)}")
            raise
        finally:
            cursor.close()
