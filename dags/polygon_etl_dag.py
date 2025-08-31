"""
Polygon API ETL Pipeline DAG

This DAG fetches stock data from Polygon.io API, flattens the data,
and loads it into a MySQL database.

Tasks:
1. Extract: Fetch stock data from Polygon API
2. Transform: Flatten and process the data
3. Load: Insert data into MySQL database
"""

from datetime import datetime, timedelta
import logging
from airflow.decorators import dag, task
from airflow.providers.mysql.hooks.mysql import MySqlHook
from airflow.models import Variable
import sys
import os

# Add include directory to path for imports
sys.path.append(os.path.join(os.path.dirname(__file__), '..', 'include'))

from polygon_utils import PolygonAPIClient, DataProcessor, MySQLLoader


# Default arguments for the DAG
default_args = {
    'owner': 'data_engineering_team',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

@dag(
    dag_id='polygon_api_etl',
    default_args=default_args,
    description='ETL pipeline for Polygon API stock data',
    schedule="0 9 * * 1-5",  # Run at 9 AM on weekdays
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=['etl', 'polygon', 'stocks', 'mysql']
)
def polygon_etl_pipeline():
    
    @task(
        task_id="extract_stock_data",
        doc_md="""
        Extract stock data from Polygon.io API
        
        This task fetches aggregated stock data for specified tickers
        from the Polygon.io API.
        """
    )
    def extract_data(**context):
        """Extract stock data from Polygon API"""
        
        # Get configuration from Airflow Variables
        try:
            api_key = Variable.get("polygon_api_key")
            tickers = Variable.get("stock_tickers", default_var="AAPL,GOOGL,MSFT").split(",")
        except Exception as e:
            logging.error(f"Error getting Airflow variables: {e}")
            # Fallback for testing (remove in production)
            api_key = "YTqmAzIOSPcyFt9saxJVRArYJOHMQOQfq"  # Replace with your API key
            tickers = ["AAPL", "GOOGL", "MSFT"]
        
        # Initialize API client
        client = PolygonAPIClient(api_key)
        
        # Calculate date range (previous business day)
        execution_date = context['execution_date']
        from_date = execution_date.strftime('%Y-%m-%d')
        to_date = execution_date.strftime('%Y-%m-%d')
        
        all_data = []
        
        for ticker in tickers:
            ticker = ticker.strip()
            logging.info(f"Fetching data for ticker: {ticker}")
            
            try:
                data = client.get_stock_aggregates(
                    ticker=ticker,
                    from_date=from_date,
                    to_date=to_date
                )
                
                if data and 'results' in data and data['results']:
                    data['ticker'] = ticker  # Ensure ticker is in the response
                    all_data.append(data)
                    logging.info(f"Successfully fetched {len(data['results'])} records for {ticker}")
                else:
                    logging.warning(f"No data found for ticker {ticker} on {from_date}")
                    
            except Exception as e:
                logging.error(f"Error fetching data for {ticker}: {str(e)}")
                # Continue with other tickers instead of failing completely
                continue
        
        if not all_data:
            raise ValueError("No data was successfully extracted from any ticker")
            
        logging.info(f"Total API responses collected: {len(all_data)}")
        return all_data
    
    @task(
        task_id="transform_data", 
        doc_md="""
        Transform and flatten the extracted stock data
        
        This task processes the raw API response data, flattens nested structures,
        adds calculated fields, and prepares the data for loading into MySQL.
        """
    )
    def transform_data(raw_data):
        """Transform and flatten the stock data"""
        
        if not raw_data:
            raise ValueError("No raw data provided for transformation")
        
        processor = DataProcessor()
        all_dataframes = []
        
        for api_response in raw_data:
            try:
                # Flatten the API response
                df = processor.flatten_stock_data(api_response)
                
                if not df.empty:
                    # Validate the data
                    if processor.validate_data(df):
                        all_dataframes.append(df)
                        logging.info(f"Processed {len(df)} rows for ticker {df['ticker'].iloc[0] if 'ticker' in df.columns else 'unknown'}")
                    else:
                        logging.warning("Data validation failed for one of the API responses")
                else:
                    logging.warning("Empty DataFrame after processing API response")
                    
            except Exception as e:
                logging.error(f"Error processing API response: {str(e)}")
                continue
        
        if not all_dataframes:
            raise ValueError("No valid data frames were created during transformation")
        
        # Combine all dataframes
        import pandas as pd
        final_df = pd.concat(all_dataframes, ignore_index=True)
        
        logging.info(f"Final combined dataset has {len(final_df)} rows")
        
        # Convert DataFrame to dict for XCom serialization
        return final_df.to_dict('records')
    
    @task(
        task_id="load_to_mysql",
        doc_md="""
        Load transformed data into MySQL database
        
        This task takes the flattened and processed stock data and
        inserts it into the MySQL database table.
        """
    )
    def load_data(transformed_data):
        """Load data into MySQL database"""
        
        if not transformed_data:
            raise ValueError("No transformed data provided for loading")
        
        # Convert back to DataFrame
        import pandas as pd
        df = pd.DataFrame(transformed_data)
        
        logging.info(f"Loading {len(df)} rows to MySQL")
        
        # Get MySQL connection using Airflow hook
        mysql_hook = MySqlHook(mysql_conn_id='mysql_default')
        connection = mysql_hook.get_conn()
        
        try:
            # Load data using our utility class
            loader = MySQLLoader()
            loader.load_dataframe_to_mysql(df, connection, table_name='polygon_stock_data')
            
            logging.info(f"Successfully loaded {len(df)} rows to MySQL")
            
        except Exception as e:
            logging.error(f"Error loading data to MySQL: {str(e)}")
            raise
        finally:
            connection.close()
    
    @task(
        task_id="data_quality_check",
        doc_md="""
        Perform basic data quality checks
        
        This task runs some basic validation queries to ensure
        the data was loaded correctly.
        """
    )
    def quality_check(**context):
        """Run data quality checks"""
        
        mysql_hook = MySqlHook(mysql_conn_id='mysql_default')
        
        # Check record count for today
        execution_date = context['execution_date'].strftime('%Y-%m-%d')
        
        count_query = f"""
        SELECT COUNT(*) as record_count 
        FROM polygon_stock_data 
        WHERE DATE(timestamp) = '{execution_date}'
        """
        
        result = mysql_hook.get_first(count_query)
        record_count = result[0] if result else 0
        
        logging.info(f"Quality check: {record_count} records found for {execution_date}")
        
        if record_count == 0:
            raise ValueError(f"No records found in database for {execution_date}")
        
        # Check for null values in critical columns
        null_check_query = """
        SELECT 
            SUM(CASE WHEN ticker IS NULL THEN 1 ELSE 0 END) as null_tickers,
            SUM(CASE WHEN close_price IS NULL THEN 1 ELSE 0 END) as null_prices,
            SUM(CASE WHEN volume IS NULL THEN 1 ELSE 0 END) as null_volumes
        FROM polygon_stock_data 
        WHERE DATE(timestamp) = %s
        """
        
        null_result = mysql_hook.get_first(null_check_query, parameters=[execution_date])
        
        if null_result and any(null_result):
            logging.warning(f"Found null values: tickers={null_result[0]}, prices={null_result[1]}, volumes={null_result[2]}")
        
        return {"record_count": record_count, "date": execution_date}
    
    # Define task dependencies
    extracted_data = extract_data()
    transformed_data = transform_data(extracted_data)
    loaded_data = load_data(transformed_data)
    quality_results = quality_check()
    
    # Set dependencies
    extracted_data >> transformed_data >> loaded_data >> quality_results

# Instantiate the DAG
polygon_etl_dag = polygon_etl_pipeline()
