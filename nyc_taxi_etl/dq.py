"""
Data quality module for NYC Taxi ETL pipeline using Great Expectations.
"""

import pandas as pd
from typing import Dict, List, Optional
from sqlalchemy import create_engine, text
from sqlalchemy.exc import SQLAlchemyError
import great_expectations as ge
from great_expectations.core.batch import RuntimeBatchRequest
from great_expectations.data_context import BaseDataContext
from great_expectations.data_context.types.resource_identifiers import GeCloudIdentifier

from .config import config
from .utils import setup_logging


logger = setup_logging(__name__)


class DataQualityChecker:
    """Data quality checker using Great Expectations."""
    
    def __init__(self, engine=None):
        """Initialize data quality checker.
        
        Args:
            engine: SQLAlchemy engine (optional)
        """
        self.engine = engine or create_engine(config.get_database_url())
        self.dq_config = config.data_quality
        
        # Initialize Great Expectations context
        try:
            self.context = ge.get_context()
        except Exception as e:
            logger.warning(f"Could not initialize Great Expectations context: {e}")
            self.context = None
    
    def run_basic_checks(self, df: pd.DataFrame) -> Dict[str, bool]:
        """Run basic data quality checks.
        
        Args:
            df: DataFrame to check
            
        Returns:
            Dictionary with check results
        """
        logger.info("Running basic data quality checks")
        
        results = {}
        
        # Check 1: Row count > 0
        results['row_count_positive'] = len(df) > 0
        logger.info(f"Row count check: {results['row_count_positive']} ({len(df):,} rows)")
        
        # Check 2: Required columns exist
        required_columns = [
            'pickup_datetime', 'dropoff_datetime', 'trip_distance', 
            'fare_amount', 'total_amount', 'passenger_count'
        ]
        
        missing_columns = [col for col in required_columns if col not in df.columns]
        results['required_columns_exist'] = len(missing_columns) == 0
        
        if missing_columns:
            logger.warning(f"Missing required columns: {missing_columns}")
        else:
            logger.info("All required columns exist")
        
        # Check 3: No null values in critical columns
        critical_columns = ['pickup_datetime', 'dropoff_datetime', 'total_amount']
        available_critical = [col for col in critical_columns if col in df.columns]
        
        null_counts = {}
        for col in available_critical:
            null_count = df[col].isnull().sum()
            null_counts[col] = null_count
            results[f'no_nulls_{col}'] = null_count == 0
            
            if null_count > 0:
                logger.warning(f"Found {null_count:,} null values in {col}")
            else:
                logger.info(f"No null values in {col}")
        
        # Check 4: Value range checks
        if 'trip_distance' in df.columns:
            min_distance = self.dq_config['min_trip_distance']
            max_distance = self.dq_config['max_trip_distance']
            
            valid_distance = (
                (df['trip_distance'] >= min_distance) & 
                (df['trip_distance'] <= max_distance)
            ).all()
            
            results['trip_distance_in_range'] = valid_distance
            logger.info(f"Trip distance range check: {valid_distance}")
        
        if 'fare_amount' in df.columns:
            min_fare = self.dq_config['min_fare_amount']
            max_fare = self.dq_config['max_fare_amount']
            
            valid_fare = (
                (df['fare_amount'] >= min_fare) & 
                (df['fare_amount'] <= max_fare)
            ).all()
            
            results['fare_amount_in_range'] = valid_fare
            logger.info(f"Fare amount range check: {valid_fare}")
        
        if 'passenger_count' in df.columns:
            min_passengers = self.dq_config['min_passenger_count']
            max_passengers = self.dq_config['max_passenger_count']
            
            valid_passengers = (
                (df['passenger_count'] >= min_passengers) & 
                (df['passenger_count'] <= max_passengers)
            ).all()
            
            results['passenger_count_in_range'] = valid_passengers
            logger.info(f"Passenger count range check: {valid_passengers}")
        
        # Check 5: Trip duration is positive
        if 'trip_duration' in df.columns:
            positive_duration = (df['trip_duration'] > 0).all()
            results['trip_duration_positive'] = positive_duration
            logger.info(f"Trip duration positive check: {positive_duration}")
        
        # Check 6: Dropoff time is after pickup time
        if 'pickup_datetime' in df.columns and 'dropoff_datetime' in df.columns:
            valid_times = (df['dropoff_datetime'] > df['pickup_datetime']).all()
            results['dropoff_after_pickup'] = valid_times
            logger.info(f"Dropoff after pickup check: {valid_times}")
        
        return results
    
    def run_great_expectations_checks(self, df: pd.DataFrame) -> Dict[str, bool]:
        """Run Great Expectations data quality checks.
        
        Args:
            df: DataFrame to check
            
        Returns:
            Dictionary with check results
        """
        if self.context is None:
            logger.warning("Great Expectations context not available, skipping GE checks")
            return {}
        
        logger.info("Running Great Expectations data quality checks")
        
        results = {}
        
        try:
            # Create batch request
            batch_request = RuntimeBatchRequest(
                datasource_name="pandas_datasource",
                data_connector_name="default_runtime_data_connector_name",
                data_asset_name="nyc_taxi_data",
                runtime_parameters={"batch_data": df},
                batch_identifiers={"default_identifier_name": "default_identifier"}
            )
            
            # Check 1: Expect column values to not be null
            if 'pickup_datetime' in df.columns:
                result = self.context.run_expectation_suite(
                    expectation_suite_name="nyc_taxi_suite",
                    batch_request=batch_request
                )
                results['ge_pickup_datetime_not_null'] = result.success
            
            # Check 2: Expect column values to be between set values
            if 'trip_distance' in df.columns:
                result = self.context.run_expectation_suite(
                    expectation_suite_name="nyc_taxi_suite",
                    batch_request=batch_request
                )
                results['ge_trip_distance_in_range'] = result.success
            
            # Check 3: Expect column values to be unique
            if 'trip_id' in df.columns:
                result = self.context.run_expectation_suite(
                    expectation_suite_name="nyc_taxi_suite",
                    batch_request=batch_request
                )
                results['ge_trip_id_unique'] = result.success
            
        except Exception as e:
            logger.error(f"Error running Great Expectations checks: {e}")
            results['ge_checks_failed'] = False
        
        return results
    
    def check_database_data_quality(self) -> Dict[str, bool]:
        """Check data quality in the database.
        
        Returns:
            Dictionary with check results
        """
        logger.info("Checking database data quality")
        
        results = {}
        
        try:
            # Check 1: Fact table has data
            query = text("SELECT COUNT(*) FROM dw.fact_trips")
            with self.engine.connect() as conn:
                fact_count = conn.execute(query).scalar()
            
            results['fact_table_has_data'] = fact_count > 0
            logger.info(f"Fact table data check: {results['fact_table_has_data']} ({fact_count:,} rows)")
            
            # Check 2: No duplicate trip IDs
            query = text("""
                SELECT COUNT(*) - COUNT(DISTINCT trip_id) 
                FROM dw.fact_trips
            """)
            with self.engine.connect() as conn:
                duplicate_count = conn.execute(query).scalar()
            
            results['no_duplicate_trip_ids'] = duplicate_count == 0
            logger.info(f"Duplicate trip IDs check: {results['no_duplicate_trip_ids']} ({duplicate_count} duplicates)")
            
            # Check 3: All trips have valid pickup times
            query = text("""
                SELECT COUNT(*) 
                FROM dw.fact_trips 
                WHERE pickup_datetime IS NULL OR pickup_datetime < '2010-01-01'
            """)
            with self.engine.connect() as conn:
                invalid_pickup_count = conn.execute(query).scalar()
            
            results['valid_pickup_times'] = invalid_pickup_count == 0
            logger.info(f"Valid pickup times check: {results['valid_pickup_times']} ({invalid_pickup_count} invalid)")
            
            # Check 4: All trips have positive amounts
            query = text("""
                SELECT COUNT(*) 
                FROM dw.fact_trips 
                WHERE total_amount <= 0
            """)
            with self.engine.connect() as conn:
                invalid_amount_count = conn.execute(query).scalar()
            
            results['positive_total_amounts'] = invalid_amount_count == 0
            logger.info(f"Positive total amounts check: {results['positive_total_amounts']} ({invalid_amount_count} invalid)")
            
            # Check 5: Zone IDs exist in dimension table
            query = text("""
                SELECT COUNT(*) 
                FROM dw.fact_trips f
                LEFT JOIN dw.dim_zones z ON f.pickup_zone_id = z.zone_id
                WHERE z.zone_id IS NULL AND f.pickup_zone_id != 0
            """)
            with self.engine.connect() as conn:
                invalid_zone_count = conn.execute(query).scalar()
            
            results['valid_zone_references'] = invalid_zone_count == 0
            logger.info(f"Valid zone references check: {results['valid_zone_references']} ({invalid_zone_count} invalid)")
            
        except SQLAlchemyError as e:
            logger.error(f"Database error during data quality check: {e}")
            results['database_checks_failed'] = False
        
        return results
    
    def save_dq_results(self, results: Dict[str, bool], check_type: str = "basic") -> bool:
        """Save data quality check results to database.
        
        Args:
            results: Dictionary with check results
            check_type: Type of check performed
            
        Returns:
            True if successful, False otherwise
        """
        try:
            logger.info(f"Saving {len(results)} data quality check results")
            
            # Convert results to JSONB format
            details = {
                'check_type': check_type,
                'total_checks': len(results),
                'passed_checks': sum(results.values()),
                'failed_checks': len(results) - sum(results.values()),
                'check_results': results
            }
            
            # Overall result (all checks must pass)
            overall_result = all(results.values())
            
            query = text("""
                INSERT INTO staging.dq_results (check_name, check_result, details)
                VALUES (:check_name, :check_result, :details)
            """)
            
            with self.engine.connect() as conn:
                conn.execute(query, {
                    'check_name': f"{check_type}_checks",
                    'check_result': overall_result,
                    'details': details
                })
                conn.commit()
            
            logger.info(f"Data quality results saved: {overall_result}")
            return True
            
        except SQLAlchemyError as e:
            logger.error(f"Error saving data quality results: {e}")
            return False
    
    def get_dq_history(self, limit: int = 10) -> List[Dict]:
        """Get data quality check history.
        
        Args:
            limit: Maximum number of results to return
            
        Returns:
            List of data quality check results
        """
        try:
            query = text("""
                SELECT check_name, check_result, details, checked_at
                FROM staging.dq_results
                ORDER BY checked_at DESC
                LIMIT :limit
            """)
            
            with self.engine.connect() as conn:
                result = conn.execute(query, {'limit': limit})
                rows = result.fetchall()
            
            return [
                {
                    'check_name': row[0],
                    'check_result': row[1],
                    'details': row[2],
                    'checked_at': row[3]
                }
                for row in rows
            ]
            
        except SQLAlchemyError as e:
            logger.error(f"Error getting DQ history: {e}")
            return []
    
    def run_all_checks(self, df: Optional[pd.DataFrame] = None) -> Dict[str, bool]:
        """Run all data quality checks.
        
        Args:
            df: DataFrame to check (optional, for basic checks)
            
        Returns:
            Dictionary with all check results
        """
        logger.info("Running all data quality checks")
        
        all_results = {}
        
        # Run basic checks if DataFrame provided
        if df is not None:
            basic_results = self.run_basic_checks(df)
            all_results.update(basic_results)
            self.save_dq_results(basic_results, "basic")
        
        # Run Great Expectations checks if DataFrame provided
        if df is not None:
            ge_results = self.run_great_expectations_checks(df)
            all_results.update(ge_results)
            self.save_dq_results(ge_results, "great_expectations")
        
        # Run database checks
        db_results = self.check_database_data_quality()
        all_results.update(db_results)
        self.save_dq_results(db_results, "database")
        
        # Overall result
        overall_result = all(all_results.values())
        all_results['overall_quality_pass'] = overall_result
        
        logger.info(f"All data quality checks complete: {overall_result}")
        logger.info(f"Passed: {sum(all_results.values())}/{len(all_results)} checks")
        
        return all_results
    
    def generate_dq_report(self) -> str:
        """Generate a data quality report.
        
        Returns:
            Formatted report string
        """
        logger.info("Generating data quality report")
        
        # Get recent DQ results
        dq_history = self.get_dq_history(5)
        
        if not dq_history:
            return "No data quality check history found."
        
        report_lines = [
            "# NYC Taxi ETL - Data Quality Report",
            "",
            f"Generated: {pd.Timestamp.now().strftime('%Y-%m-%d %H:%M:%S')}",
            "",
            "## Recent Check Results",
            ""
        ]
        
        for result in dq_history:
            report_lines.extend([
                f"### {result['check_name']}",
                f"- **Status**: {'✅ PASS' if result['check_result'] else '❌ FAIL'}",
                f"- **Checked**: {result['checked_at']}",
                ""
            ])
            
            if result['details']:
                details = result['details']
                report_lines.extend([
                    f"- **Total Checks**: {details.get('total_checks', 'N/A')}",
                    f"- **Passed**: {details.get('passed_checks', 'N/A')}",
                    f"- **Failed**: {details.get('failed_checks', 'N/A')}",
                    ""
                ])
        
        # Get database statistics
        try:
            query = text("""
                SELECT 
                    COUNT(*) as total_trips,
                    COUNT(DISTINCT pickup_zone_id) as unique_pickup_zones,
                    COUNT(DISTINCT dropoff_zone_id) as unique_dropoff_zones,
                    AVG(total_amount) as avg_fare,
                    AVG(trip_distance) as avg_distance
                FROM dw.fact_trips
            """)
            
            with self.engine.connect() as conn:
                stats = conn.execute(query).fetchone()
            
            report_lines.extend([
                "## Database Statistics",
                "",
                f"- **Total Trips**: {stats[0]:,}",
                f"- **Unique Pickup Zones**: {stats[1]:,}",
                f"- **Unique Dropoff Zones**: {stats[2]:,}",
                f"- **Average Fare**: ${stats[3]:.2f}",
                f"- **Average Distance**: {stats[4]:.2f} miles",
                ""
            ])
            
        except SQLAlchemyError as e:
            report_lines.extend([
                "## Database Statistics",
                "",
                f"Error retrieving statistics: {e}",
                ""
            ])
        
        return "\n".join(report_lines)
