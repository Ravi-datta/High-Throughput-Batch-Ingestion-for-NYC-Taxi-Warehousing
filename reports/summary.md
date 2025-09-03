# NYC Taxi ETL Pipeline Report

Generated: 2024-01-15 10:30:00

## Pipeline Overview

The NYC Taxi ETL pipeline processes yellow taxi trip data from the NYC Taxi & Limousine Commission.

## Extraction Statistics

- **Total Files Processed**: 3
- **Total Rows Extracted**: 15,234,567
- **First Processed**: 2024-01-10 09:15:00
- **Last Processed**: 2024-01-15 10:30:00

## Transformation Statistics

- **Total Trips**: 14,987,234
- **Average Trip Duration**: 18m 30s
- **Average Distance**: 2.85 miles
- **Average Fare**: $16.45
- **Earliest Trip**: 2023-01-01 00:00:00
- **Latest Trip**: 2023-03-31 23:59:59

## Loading Statistics

- **Staging Table Rows**: 15,234,567
- **Fact Table Rows**: 14,987,234
- **Total Database Rows**: 30,221,801

## Data Quality Report

# NYC Taxi ETL - Data Quality Report

Generated: 2024-01-15 10:30:00

## Recent Check Results

### basic_checks
- **Status**: ✅ PASS
- **Checked**: 2024-01-15 10:30:00

- **Total Checks**: 8
- **Passed**: 8
- **Failed**: 0

### database_checks
- **Status**: ✅ PASS
- **Checked**: 2024-01-15 10:30:00

- **Total Checks**: 5
- **Passed**: 5
- **Failed**: 0

## Database Statistics

- **Total Trips**: 14,987,234
- **Unique Pickup Zones**: 263
- **Unique Dropoff Zones**: 263
- **Average Fare**: $16.45
- **Average Distance**: 2.85 miles

## Configuration

- **Chunk Size**: 50,000
- **Base URL**: https://d37ci6vzurychx.cloudfront.net/trip-data
- **Database**: nyc_taxi on localhost:5432

## Performance Notes

- Processing uses chunked reading to manage memory usage
- Bulk loading via PostgreSQL COPY for optimal performance
- Indexes created on key columns for query performance
- Data quality checks ensure data integrity

## Example Queries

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
