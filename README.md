# Polygon API ETL Pipeline

A production-ready ETL pipeline that extracts stock market data from Polygon.io API, transforms and flattens the data, and loads it into MySQL database using Apache Airflow.

## 🏗️ Architecture

```
Polygon.io API → Data Processing → MySQL Database
     ↓               ↓                 ↓
  JSON Data    Flattened Data    Structured Tables
```

## ✨ Features

- **Real-time Data Extraction**: Fetches stock data from Polygon.io API
- **Data Transformation**: Flattens JSON and adds calculated fields
- **MySQL Storage**: Robust database schema with proper indexing
- **Airflow Integration**: Production DAG with task dependencies
- **Data Validation**: Built-in quality checks and error handling
- **Standalone Mode**: Independent execution for testing

## 🛠️ Quick Setup

### 1. Environment Setup
```bash
python3 -m venv venv
source venv/bin/activate
pip install pandas requests mysql-connector-python
```

### 2. MySQL Setup
```bash
brew install mysql
brew services start mysql
mysql -u root -e "CREATE DATABASE polygon_etl;"
```

### 3. Configuration
Update your API key in `run_pipeline.py`:
```python
API_KEY = "YOUR_POLYGON_API_KEY_HERE"
```

## 🚀 Usage

### Standalone Mode (Each User's Local Environment)
```bash
source venv/bin/activate
python run_pipeline.py
```

### Airflow Mode
```bash
astro dev start
# Access http://localhost:8080 (admin/admin)
# Trigger DAG: polygon_api_etl
```

### 🔍 Viewing Data (Each User's Local Access)
```bash
# View via phpMyAdmin (each user's localhost)
docker-compose -f docker-compose.phpmyadmin.yml up -d
# Access: http://localhost:8080

# View via MySQL CLI (each user's local MySQL)
mysql -u root polygon_etl -e "SELECT * FROM polygon_stock_data LIMIT 5;"
```

**Note**: When you share this repo, each user runs their own local instance with their own data and localhost access.

## 📁 Project Structure

```
data_engineering/
├── dags/
│   └── polygon_etl_dag.py          # Main Airflow DAG
├── include/
│   └── polygon_utils.py            # ETL utility functions
├── sql_init/
│   └── 01_create_database.sql      # Database schema
├── airflow_settings.yaml          # Airflow configuration
├── run_pipeline.py                # Standalone runner
├── requirements.txt               # Dependencies
└── README.md                      # This file
```

## 📊 Data Pipeline

### 1. Extract
- Fetches stock data from Polygon.io API
- Handles multiple tickers (AAPL, GOOGL, MSFT, etc.)
- Date range: Last 7 days to capture trading days

### 2. Transform
- Flattens nested JSON structures
- Adds calculated fields:
  - Price change and percentage
  - High-low spread
  - Volume weighted average price
- Data validation and quality checks

### 3. Load
- Stores in MySQL `polygon_stock_data` table
- Auto-creates schema if not exists
- Proper indexing for performance

## 🗄️ Database Schema

### `polygon_stock_data` Table
| Column | Type | Description |
|--------|------|-------------|
| ticker | VARCHAR(10) | Stock symbol (AAPL, GOOGL) |
| timestamp | DATETIME | Trading date/time |
| open_price | DECIMAL(15,4) | Opening price |
| close_price | DECIMAL(15,4) | Closing price |
| high_price | DECIMAL(15,4) | Daily high |
| low_price | DECIMAL(15,4) | Daily low |
| volume | BIGINT | Trading volume |
| price_change | DECIMAL(15,4) | Price change (close - open) |
| price_change_percent | DECIMAL(8,4) | Change percentage |
| etl_timestamp | DATETIME | Processing timestamp |

## 🔄 Airflow DAG Details

- **Schedule**: Weekdays at 9:00 AM (`0 9 * * 1-5`)
- **Tasks**: Extract → Transform → Load → Quality Check
- **Retries**: 2 with 5-minute delay
- **Catchup**: Disabled

## 📊 Sample Output

```bash
2025-08-31 17:16:24 - INFO - Starting Polygon ETL Pipeline...
2025-08-31 17:16:25 - INFO - Successfully fetched 5 records for AAPL
2025-08-31 17:16:25 - INFO - Transformed 5 rows of data  
2025-08-31 17:16:25 - INFO - Successfully inserted 5 rows into polygon_stock_data
2025-08-31 17:16:25 - INFO - ETL Pipeline completed successfully!
```

### Data Verification
```sql
SELECT ticker, DATE(timestamp) as date, close_price, volume 
FROM polygon_stock_data 
ORDER BY timestamp DESC LIMIT 5;
```

Results:
```
+--------+------------+-------------+----------+
| ticker | date       | close_price | volume   |
+--------+------------+-------------+----------+
| AAPL   | 2025-08-29 |    232.1400 | 39418437 |
| AAPL   | 2025-08-28 |    232.5600 | 38074700 |
| AAPL   | 2025-08-27 |    230.4900 | 31259513 |
+--------+------------+-------------+----------+
```

## ⚡ API Rate Limits

### Polygon.io Free Tier
- **5 calls per minute**
- **2 years historical data**
- **Recommendation**: Use 1-2 tickers max

### Rate Limit Handling
- Sequential processing to avoid 429 errors
- Graceful error handling
- Continues with successful tickers

## 🐛 Troubleshooting

### Common Issues

**MySQL Connection Error**
```bash
Error: Access denied for user 'root'@'localhost'
```
**Solution**: Use `127.0.0.1` instead of `localhost`

**API Rate Limit**
```bash
Error: 429 Too Many Requests
```
**Solution**: Reduce tickers or upgrade API plan

**No Data Found**
```bash
Warning: No data found for ticker
```
**Solution**: Check if markets were open, try different date range

## 🚀 Future Enhancements

- [ ] Multiple data sources support
- [ ] Real-time streaming integration
- [ ] Data quality dashboard
- [ ] Alert system (email/Slack)
- [ ] Historical data backfill
- [ ] Container deployment

## 📞 Support

1. Check troubleshooting section
2. Review [Polygon.io docs](https://polygon.io/docs)
3. Check [Airflow docs](https://airflow.apache.org/docs/)

---

**Successfully processes real stock market data from Polygon.io API! 🚀📈**