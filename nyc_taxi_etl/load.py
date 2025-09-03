"""
Data loading module for NYC Taxi ETL pipeline.
"""

import io
import pandas as pd
from typing import List, Optional
from sqlalchemy import create_engine, text
from sqlalchemy.exc import SQLAlchemyError

from .config import config
from .utils import setup_logging, create_progress_bar


logger = setup_logging(__name__)


class DataLoader:
    """Data loading class for NYC Taxi data."""
    
    def __init__(self, engine=None):
        """Initialize data loader.
        
        Args:
            engine: SQLAlchemy engine (optional)
        """
        self.engine = engine or create_engine(config.get_database_url())
        self.chunk_size = config.etl['chunk_size']
        
    def load_to_staging(self, df: pd.DataFrame) -> bool:
        """Load data to staging table.
        
        Args:
            df: DataFrame to load
            
        Returns:
            True if successful, False otherwise
        """
        try:
            logger.info(f"Loading {len(df):,} rows to staging table")
            
            # Prepare data for staging table
            staging_df = df.copy()
            
            # Ensure all required columns exist
            required_columns = [
                'vendor_id', 'pickup_datetime', 'dropoff_datetime', 'passenger_count',
                'trip_distance', 'pickup_longitude', 'pickup_latitude', 'rate_code_id',
                'store_and_fwd_flag', 'dropoff_longitude', 'dropoff_latitude',
                'payment_type', 'fare_amount', 'extra', 'mta_tax', 'tip_amount',
                'tolls_amount', 'improvement_surcharge', 'total_amount',
                'congestion_surcharge', 'airport_fee', 'pickup_location_id',
                'dropoff_location_id', 'file_checksum', 'processed_at'
            ]
            
            # Add missing columns with default values
            for col in required_columns:
                if col not in staging_df.columns:
                    if col in ['pickup_longitude', 'pickup_latitude', 'dropoff_longitude', 'dropoff_latitude']:
                        staging_df[col] = 0.0
                    elif col in ['rate_code_id', 'airport_fee']:
                        staging_df[col] = 0
                    elif col == 'store_and_fwd_flag':
                        staging_df[col] = 'N'
                    elif col in ['extra', 'mta_tax', 'tolls_amount', 'improvement_surcharge', 'congestion_surcharge']:
                        staging_df[col] = 0.0
                    else:
                        staging_df[col] = None
            
            # Load in chunks to avoid memory issues
            total_rows = 0
            chunks = [staging_df[i:i + self.chunk_size] for i in range(0, len(staging_df), self.chunk_size)]
            
            with create_progress_bar(len(chunks), "Loading to staging"):
                for chunk in chunks:
                    # Use COPY for efficient bulk loading
                    output = io.StringIO()
                    chunk.to_csv(output, index=False, header=False)
                    output.seek(0)
                    
                    # Get column names
                    columns = list(chunk.columns)
                    
                    # Create COPY statement
                    copy_sql = f"""
                        COPY staging.taxi_trips_raw ({', '.join(columns)})
                        FROM STDIN WITH (FORMAT CSV, DELIMITER ',')
                    """
                    
                    with self.engine.raw_connection() as conn:
                        with conn.cursor() as cursor:
                            cursor.copy_expert(copy_sql, output)
                        conn.commit()
                    
                    total_rows += len(chunk)
            
            logger.info(f"Successfully loaded {total_rows:,} rows to staging table")
            return True
            
        except Exception as e:
            logger.error(f"Error loading to staging: {e}")
            return False
    
    def load_to_fact_table(self, df: pd.DataFrame) -> bool:
        """Load data to fact table.
        
        Args:
            df: DataFrame to load
            
        Returns:
            True if successful, False otherwise
        """
        try:
            logger.info(f"Loading {len(df):,} rows to fact table")
            
            # Prepare data for fact table
            fact_df = df.copy()
            
            # Ensure all required columns exist
            required_columns = [
                'pickup_datetime', 'dropoff_datetime', 'trip_duration',
                'pickup_zone_id', 'dropoff_zone_id', 'passenger_count',
                'trip_distance', 'fare_amount', 'tip_amount', 'total_amount',
                'payment_type', 'vendor_id'
            ]
            
            # Add missing columns with default values
            for col in required_columns:
                if col not in fact_df.columns:
                    if col in ['pickup_zone_id', 'dropoff_zone_id', 'payment_type', 'vendor_id']:
                        fact_df[col] = 0
                    elif col in ['passenger_count']:
                        fact_df[col] = 1
                    elif col in ['trip_duration']:
                        fact_df[col] = 0
                    elif col in ['trip_distance', 'fare_amount', 'tip_amount', 'total_amount']:
                        fact_df[col] = 0.0
            
            # Load in chunks
            total_rows = 0
            chunks = [fact_df[i:i + self.chunk_size] for i in range(0, len(fact_df), self.chunk_size)]
            
            with create_progress_bar(len(chunks), "Loading to fact table"):
                for chunk in chunks:
                    # Use COPY for efficient bulk loading
                    output = io.StringIO()
                    chunk.to_csv(output, index=False, header=False)
                    output.seek(0)
                    
                    # Get column names
                    columns = list(chunk.columns)
                    
                    # Create COPY statement
                    copy_sql = f"""
                        COPY dw.fact_trips ({', '.join(columns)})
                        FROM STDIN WITH (FORMAT CSV, DELIMITER ',')
                    """
                    
                    with self.engine.raw_connection() as conn:
                        with conn.cursor() as cursor:
                            cursor.copy_expert(copy_sql, output)
                        conn.commit()
                    
                    total_rows += len(chunk)
            
            logger.info(f"Successfully loaded {total_rows:,} rows to fact table")
            return True
            
        except Exception as e:
            logger.error(f"Error loading to fact table: {e}")
            return False
    
    def load_dataframes(self, dataframes: List[pd.DataFrame], load_staging: bool = True) -> bool:
        """Load multiple DataFrames to database.
        
        Args:
            dataframes: List of DataFrames to load
            load_staging: Whether to load to staging table
            
        Returns:
            True if successful, False otherwise
        """
        logger.info(f"Loading {len(dataframes)} DataFrames to database")
        
        total_rows = 0
        
        for i, df in enumerate(dataframes):
            logger.info(f"Loading DataFrame {i+1}/{len(dataframes)}")
            
            # Load to staging if requested
            if load_staging:
                if not self.load_to_staging(df):
                    logger.error(f"Failed to load DataFrame {i+1} to staging")
                    return False
            
            # Load to fact table
            if not self.load_to_fact_table(df):
                logger.error(f"Failed to load DataFrame {i+1} to fact table")
                return False
            
            total_rows += len(df)
            logger.info(f"Successfully loaded DataFrame {i+1}: {len(df):,} rows")
        
        logger.info(f"All DataFrames loaded successfully: {total_rows:,} total rows")
        return True
    
    def clear_staging_table(self) -> bool:
        """Clear staging table.
        
        Returns:
            True if successful, False otherwise
        """
        try:
            logger.info("Clearing staging table")
            
            query = text("DELETE FROM staging.taxi_trips_raw")
            
            with self.engine.connect() as conn:
                result = conn.execute(query)
                conn.commit()
            
            logger.info(f"Cleared {result.rowcount:,} rows from staging table")
            return True
            
        except SQLAlchemyError as e:
            logger.error(f"Error clearing staging table: {e}")
            return False
    
    def get_loading_stats(self) -> dict:
        """Get loading statistics.
        
        Returns:
            Dictionary with loading stats
        """
        try:
            # Get staging table stats
            staging_query = text("SELECT COUNT(*) FROM staging.taxi_trips_raw")
            
            # Get fact table stats
            fact_query = text("SELECT COUNT(*) FROM dw.fact_trips")
            
            with self.engine.connect() as conn:
                staging_count = conn.execute(staging_query).scalar()
                fact_count = conn.execute(fact_query).scalar()
            
            return {
                'staging_rows': staging_count or 0,
                'fact_rows': fact_count or 0,
                'total_rows': (staging_count or 0) + (fact_count or 0)
            }
            
        except SQLAlchemyError as e:
            logger.error(f"Database error getting loading stats: {e}")
            return {
                'staging_rows': 0,
                'fact_rows': 0,
                'total_rows': 0
            }
    
    def create_indexes(self) -> bool:
        """Create indexes for better query performance.
        
        Returns:
            True if successful, False otherwise
        """
        try:
            logger.info("Creating indexes")
            
            indexes = [
                "CREATE INDEX IF NOT EXISTS idx_fact_pickup_datetime ON dw.fact_trips(pickup_datetime)",
                "CREATE INDEX IF NOT EXISTS idx_fact_zone_id ON dw.fact_trips(pickup_zone_id, dropoff_zone_id)",
                "CREATE INDEX IF NOT EXISTS idx_fact_vendor_id ON dw.fact_trips(vendor_id)",
                "CREATE INDEX IF NOT EXISTS idx_fact_payment_type ON dw.fact_trips(payment_type)",
                "CREATE INDEX IF NOT EXISTS idx_staging_pickup_datetime ON staging.taxi_trips_raw(pickup_datetime)",
                "CREATE INDEX IF NOT EXISTS idx_staging_checksum ON staging.taxi_trips_raw(file_checksum)"
            ]
            
            with self.engine.connect() as conn:
                for index_sql in indexes:
                    conn.execute(text(index_sql))
                conn.commit()
            
            logger.info("Indexes created successfully")
            return True
            
        except SQLAlchemyError as e:
            logger.error(f"Error creating indexes: {e}")
            return False
    
    def vacuum_tables(self) -> bool:
        """Vacuum tables to reclaim space and update statistics.
        
        Returns:
            True if successful, False otherwise
        """
        try:
            logger.info("Vacuuming tables")
            
            tables = [
                "staging.taxi_trips_raw",
                "dw.fact_trips",
                "dw.dim_zones"
            ]
            
            with self.engine.connect() as conn:
                for table in tables:
                    conn.execute(text(f"VACUUM ANALYZE {table}"))
                conn.commit()
            
            logger.info("Tables vacuumed successfully")
            return True
            
        except SQLAlchemyError as e:
            logger.error(f"Error vacuuming tables: {e}")
            return False
