-- Initialize database and user for Polygon ETL
CREATE DATABASE IF NOT EXISTS polygon_etl;
USE polygon_etl;

-- Grant permissions to airflow_user
GRANT ALL PRIVILEGES ON polygon_etl.* TO 'airflow_user'@'%';
FLUSH PRIVILEGES;

-- Create the main stock data table
CREATE TABLE IF NOT EXISTS polygon_stock_data (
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
    INDEX idx_timestamp (timestamp),
    INDEX idx_ticker (ticker)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
