# NYC Taxi ETL Pipeline

A complete ETL pipeline for processing NYC Taxi data with data quality checks, analytics, and reporting.

## 🏗️ Architecture

```mermaid
graph TD
    A[NYC Taxi CSV Files] --> B[Extract Module]
    B --> C[Transform Module]
    C --> D[Data Quality Checks]
    D --> E[Load Module]
    E --> F[PostgreSQL Database]
    F --> G[Analytics Queries]
    F --> H[Reports]
    
    subgraph "Database Schema"
        F1[staging.taxi_trips_raw]
        F2[dw.fact_trips]
        F3[dw.dim_zones]
    end
    
    F --> F1
    F --> F2
    F --> F3
```

## 🚀 Quick Start

### Prerequisites
- Docker & Docker Compose
- Python 3.11+
- Poetry (recommended) or pip

### Setup

1. **Clone and setup environment:**
```bash
# Install dependencies
poetry install
# or
pip install -r requirements.txt
```

2. **Start PostgreSQL:**
```bash
make up
```

3. **Run the ETL pipeline:**
```bash
# Process 3 months of data
python -m nyc_taxi_etl.cli run --months 2023-01..2023-03

# Run data quality checks
python -m nyc_taxi_etl.cli dq

# Generate reports
python -m nyc_taxi_etl.cli report
```

## 📊 Data Dictionary

### Fact Table: `dw.fact_trips`
| Column | Type | Description |
|--------|------|-------------|
| trip_id | BIGINT | Unique trip identifier |
| pickup_datetime | TIMESTAMP | Trip pickup time |
| dropoff_datetime | TIMESTAMP | Trip dropoff time |
| trip_duration | INTEGER | Trip duration in seconds |
| pickup_zone_id | INTEGER | Pickup zone identifier |
| dropoff_zone_id | INTEGER | Dropoff zone identifier |
| passenger_count | INTEGER | Number of passengers |
| trip_distance | DECIMAL(10,2) | Trip distance in miles |
| fare_amount | DECIMAL(10,2) | Base fare amount |
| tip_amount | DECIMAL(10,2) | Tip amount |
| total_amount | DECIMAL(10,2) | Total fare amount |
| payment_type | INTEGER | Payment method code |
| vendor_id | INTEGER | Taxi vendor identifier |

### Dimension Table: `dw.dim_zones`
| Column | Type | Description |
|--------|------|-------------|
| zone_id | INTEGER | Zone identifier |
| zone_name | VARCHAR(100) | Zone name |
| borough | VARCHAR(50) | Borough name |

## 🔍 Example Analytics Queries

### Top Pickup Hours
```sql
SELECT 
    EXTRACT(hour FROM pickup_datetime) as hour,
    COUNT(*) as trip_count,
    AVG(total_amount) as avg_fare
FROM dw.fact_trips 
GROUP BY hour 
ORDER BY trip_count DESC 
LIMIT 10;
```

### Average Fare by Zone
```sql
SELECT 
    z.zone_name,
    COUNT(*) as trip_count,
    AVG(f.total_amount) as avg_fare,
    AVG(f.trip_distance) as avg_distance
FROM dw.fact_trips f
JOIN dw.dim_zones z ON f.pickup_zone_id = z.zone_id
GROUP BY z.zone_id, z.zone_name
HAVING COUNT(*) > 100
ORDER BY avg_fare DESC
LIMIT 15;
```

### Revenue by Month
```sql
SELECT 
    DATE_TRUNC('month', pickup_datetime) as month,
    COUNT(*) as trips,
    SUM(total_amount) as revenue,
    AVG(total_amount) as avg_fare
FROM dw.fact_trips
GROUP BY month
ORDER BY month;
```

## ⚡ Performance Notes

### Memory Optimization
- Processing uses chunked reading (default: 50,000 rows per chunk)
- Outliers are filtered during transformation to reduce memory usage
- Bulk loading via PostgreSQL COPY for optimal performance

### Expected Performance (Local Development)
- **1M rows**: ~2-3 minutes processing time
- **Memory usage**: ~2-4GB RAM
- **Storage**: ~500MB per month of data

### Scaling Tips
- Increase `chunk_size` for faster processing (if memory allows)
- Use parallel processing for multiple months
- Consider partitioning by date for large datasets

## 🛠️ Commands Reference

### ETL Pipeline
```bash
# Process specific months
python -m nyc_taxi_etl.cli run --months 2023-01..2023-03

# Process single month
python -m nyc_taxi_etl.cli run --months 2023-01

# Process with custom chunk size
python -m nyc_taxi_etl.cli run --months 2023-01..2023-03 --chunk-size 100000
```

### Data Quality
```bash
# Run all data quality checks
python -m nyc_taxi_etl.cli dq

# Run specific check
python -m nyc_taxi_etl.cli dq --check row_count
```

### Reporting
```bash
# Generate summary report
python -m nyc_taxi_etl.cli report

# Generate with custom output path
python -m nyc_taxi_etl.cli report --output reports/custom_report.md
```

### Database Management
```bash
# Start database
make up

# Stop database
make down

# Reset database (WARNING: deletes all data)
make reset
```

## 🧪 Testing

```bash
# Run all tests
pytest

# Run with coverage
pytest --cov=nyc_taxi_etl

# Run integration tests
pytest tests/integration/
```

## 📁 Project Structure

```
nyc_taxi_etl/
├── nyc_taxi_etl/
│   ├── __init__.py
│   ├── cli.py              # Command line interface
│   ├── extract.py          # Data extraction
│   ├── transform.py        # Data transformation
│   ├── load.py             # Data loading
│   ├── dq.py               # Data quality checks
│   ├── config.py           # Configuration management
│   └── utils.py            # Utility functions
├── tests/
│   ├── __init__.py
│   ├── test_extract.py
│   ├── test_transform.py
│   ├── test_load.py
│   └── integration/
├── docker/
│   └── init.sql            # Database initialization
├── reports/
│   └── summary.md          # Generated reports
├── analysis.ipynb          # Jupyter notebook
├── docker-compose.yml      # Database setup
├── Makefile               # Build automation
├── pyproject.toml         # Poetry configuration
├── requirements.txt       # Python dependencies
└── README.md             # This file
```

## 🔧 Configuration

Environment variables (`.env` file):
```bash
# Database
DB_HOST=localhost
DB_PORT=5432
DB_NAME=nyc_taxi
DB_USER=postgres
DB_PASSWORD=password

# ETL Settings
CHUNK_SIZE=50000
BASE_URL=https://d37ci6vzurychx.cloudfront.net/trip-data
```

## 📈 Monitoring & Logging

- All operations are logged with timestamps
- Progress bars for long-running operations
- Data quality check results are stored in the database
- Failed records are logged for investigation

## 🤝 Contributing

1. Fork the repository
2. Create a feature branch
3. Add tests for new functionality
4. Ensure all tests pass
5. Submit a pull request

## 📄 License

MIT License - see LICENSE file for details.
