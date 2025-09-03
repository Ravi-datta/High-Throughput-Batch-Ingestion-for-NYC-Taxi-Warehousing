"""
Data transformation module for NYC Taxi ETL pipeline.
"""

import pandas as pd
import numpy as np
from datetime import datetime
from typing import List, Optional, Tuple
from sqlalchemy import create_engine, text
from sqlalchemy.exc import SQLAlchemyError

from .config import config
from .utils import setup_logging, safe_divide


logger = setup_logging(__name__)


class DataTransformer:
    """Data transformation class for NYC Taxi data."""
    
    def __init__(self, engine=None):
        """Initialize data transformer.
        
        Args:
            engine: SQLAlchemy engine (optional)
        """
        self.engine = engine or create_engine(config.get_database_url())
        self.dq_config = config.data_quality
        
    def clean_datetime_columns(self, df: pd.DataFrame) -> pd.DataFrame:
        """Clean and standardize datetime columns.
        
        Args:
            df: Input DataFrame
            
        Returns:
            DataFrame with cleaned datetime columns
        """
        logger.info("Cleaning datetime columns")
        
        # Convert pickup and dropoff datetime columns
        datetime_columns = ['pickup_datetime', 'dropoff_datetime']
        
        for col in datetime_columns:
            if col in df.columns:
                # Convert to datetime, coerce errors to NaT
                df[col] = pd.to_datetime(df[col], errors='coerce')
                
                # Remove rows with invalid dates
                invalid_dates = df[col].isna()
                if invalid_dates.any():
                    logger.warning(f"Removing {invalid_dates.sum():,} rows with invalid {col}")
                    df = df[~invalid_dates].copy()
        
        return df
    
    def calculate_trip_duration(self, df: pd.DataFrame) -> pd.DataFrame:
        """Calculate trip duration in seconds.
        
        Args:
            df: Input DataFrame
            
        Returns:
            DataFrame with trip_duration column
        """
        logger.info("Calculating trip duration")
        
        if 'pickup_datetime' in df.columns and 'dropoff_datetime' in df.columns:
            # Calculate duration in seconds
            df['trip_duration'] = (
                (df['dropoff_datetime'] - df['pickup_datetime']).dt.total_seconds()
            ).astype(int)
            
            # Remove negative durations
            negative_duration = df['trip_duration'] < 0
            if negative_duration.any():
                logger.warning(f"Removing {negative_duration.sum():,} rows with negative trip duration")
                df = df[~negative_duration].copy()
        
        return df
    
    def clean_numeric_columns(self, df: pd.DataFrame) -> pd.DataFrame:
        """Clean numeric columns and handle outliers.
        
        Args:
            df: Input DataFrame
            
        Returns:
            DataFrame with cleaned numeric columns
        """
        logger.info("Cleaning numeric columns")
        
        # Clean trip_distance
        if 'trip_distance' in df.columns:
            # Convert to numeric, coerce errors to NaN
            df['trip_distance'] = pd.to_numeric(df['trip_distance'], errors='coerce')
            
            # Remove outliers
            min_distance = self.dq_config['min_trip_distance']
            max_distance = self.dq_config['max_trip_distance']
            
            invalid_distance = (
                df['trip_distance'].isna() |
                (df['trip_distance'] < min_distance) |
                (df['trip_distance'] > max_distance)
            )
            
            if invalid_distance.any():
                logger.warning(f"Removing {invalid_distance.sum():,} rows with invalid trip distance")
                df = df[~invalid_distance].copy()
        
        # Clean fare_amount
        if 'fare_amount' in df.columns:
            df['fare_amount'] = pd.to_numeric(df['fare_amount'], errors='coerce')
            
            min_fare = self.dq_config['min_fare_amount']
            max_fare = self.dq_config['max_fare_amount']
            
            invalid_fare = (
                df['fare_amount'].isna() |
                (df['fare_amount'] < min_fare) |
                (df['fare_amount'] > max_fare)
            )
            
            if invalid_fare.any():
                logger.warning(f"Removing {invalid_fare.sum():,} rows with invalid fare amount")
                df = df[~invalid_fare].copy()
        
        # Clean passenger_count
        if 'passenger_count' in df.columns:
            df['passenger_count'] = pd.to_numeric(df['passenger_count'], errors='coerce')
            
            min_passengers = self.dq_config['min_passenger_count']
            max_passengers = self.dq_config['max_passenger_count']
            
            invalid_passengers = (
                df['passenger_count'].isna() |
                (df['passenger_count'] < min_passengers) |
                (df['passenger_count'] > max_passengers)
            )
            
            if invalid_passengers.any():
                logger.warning(f"Removing {invalid_passengers.sum():,} rows with invalid passenger count")
                df = df[~invalid_passengers].copy()
        
        # Clean tip_amount
        if 'tip_amount' in df.columns:
            df['tip_amount'] = pd.to_numeric(df['tip_amount'], errors='coerce')
            df['tip_amount'] = df['tip_amount'].fillna(0)
        
        # Clean total_amount
        if 'total_amount' in df.columns:
            df['total_amount'] = pd.to_numeric(df['total_amount'], errors='coerce')
            
            invalid_total = df['total_amount'].isna() | (df['total_amount'] < 0)
            if invalid_total.any():
                logger.warning(f"Removing {invalid_total.sum():,} rows with invalid total amount")
                df = df[~invalid_total].copy()
        
        return df
    
    def clean_location_columns(self, df: pd.DataFrame) -> pd.DataFrame:
        """Clean location ID columns.
        
        Args:
            df: Input DataFrame
            
        Returns:
            DataFrame with cleaned location columns
        """
        logger.info("Cleaning location columns")
        
        location_columns = ['pickup_location_id', 'dropoff_location_id']
        
        for col in location_columns:
            if col in df.columns:
                # Convert to numeric, coerce errors to NaN
                df[col] = pd.to_numeric(df[col], errors='coerce')
                
                # Fill NaN with 0 (Unknown location)
                df[col] = df[col].fillna(0).astype(int)
        
        return df
    
    def clean_vendor_columns(self, df: pd.DataFrame) -> pd.DataFrame:
        """Clean vendor and payment type columns.
        
        Args:
            df: Input DataFrame
            
        Returns:
            DataFrame with cleaned vendor columns
        """
        logger.info("Cleaning vendor columns")
        
        # Clean vendor_id
        if 'vendor_id' in df.columns:
            df['vendor_id'] = pd.to_numeric(df['vendor_id'], errors='coerce')
            df['vendor_id'] = df['vendor_id'].fillna(0).astype(int)
        
        # Clean payment_type
        if 'payment_type' in df.columns:
            df['payment_type'] = pd.to_numeric(df['payment_type'], errors='coerce')
            df['payment_type'] = df['payment_type'].fillna(0).astype(int)
        
        return df
    
    def remove_outliers(self, df: pd.DataFrame) -> pd.DataFrame:
        """Remove statistical outliers from the data.
        
        Args:
            df: Input DataFrame
            
        Returns:
            DataFrame with outliers removed
        """
        logger.info("Removing statistical outliers")
        
        initial_rows = len(df)
        
        # Remove outliers based on trip duration
        if 'trip_duration' in df.columns:
            min_duration = self.dq_config['min_trip_duration']
            max_duration = self.dq_config['max_trip_duration']
            
            duration_outliers = (
                (df['trip_duration'] < min_duration) |
                (df['trip_duration'] > max_duration)
            )
            
            if duration_outliers.any():
                logger.warning(f"Removing {duration_outliers.sum():,} rows with outlier trip duration")
                df = df[~duration_outliers].copy()
        
        # Remove outliers based on fare per mile (if both columns exist)
        if 'total_amount' in df.columns and 'trip_distance' in df.columns:
            df['fare_per_mile'] = safe_divide(df['total_amount'], df['trip_distance'])
            
            # Remove rows with extremely high fare per mile (> $50/mile)
            fare_outliers = df['fare_per_mile'] > 50
            if fare_outliers.any():
                logger.warning(f"Removing {fare_outliers.sum():,} rows with outlier fare per mile")
                df = df[~fare_outliers].copy()
            
            # Remove the temporary column
            df = df.drop('fare_per_mile', axis=1)
        
        rows_removed = initial_rows - len(df)
        if rows_removed > 0:
            logger.info(f"Removed {rows_removed:,} outlier rows ({rows_removed/initial_rows*100:.1f}%)")
        
        return df
    
    def select_final_columns(self, df: pd.DataFrame) -> pd.DataFrame:
        """Select and rename columns for final output.
        
        Args:
            df: Input DataFrame
            
        Returns:
            DataFrame with final column selection
        """
        logger.info("Selecting final columns")
        
        # Define the columns we want in our final output
        column_mapping = {
            'pickup_datetime': 'pickup_datetime',
            'dropoff_datetime': 'dropoff_datetime',
            'trip_duration': 'trip_duration',
            'pickup_location_id': 'pickup_zone_id',
            'dropoff_location_id': 'dropoff_zone_id',
            'passenger_count': 'passenger_count',
            'trip_distance': 'trip_distance',
            'fare_amount': 'fare_amount',
            'tip_amount': 'tip_amount',
            'total_amount': 'total_amount',
            'payment_type': 'payment_type',
            'vendor_id': 'vendor_id',
            'file_checksum': 'file_checksum',
            'processed_at': 'processed_at'
        }
        
        # Select only the columns that exist in the DataFrame
        available_columns = {k: v for k, v in column_mapping.items() if k in df.columns}
        
        # Create new DataFrame with selected columns
        result_df = df[list(available_columns.keys())].copy()
        
        # Rename columns
        result_df = result_df.rename(columns=available_columns)
        
        logger.info(f"Selected {len(result_df.columns)} columns for final output")
        
        return result_df
    
    def transform_dataframe(self, df: pd.DataFrame) -> pd.DataFrame:
        """Transform a single DataFrame through all cleaning steps.
        
        Args:
            df: Input DataFrame
            
        Returns:
            Transformed DataFrame
        """
        logger.info(f"Starting transformation of {len(df):,} rows")
        
        initial_rows = len(df)
        
        # Apply all transformation steps
        df = self.clean_datetime_columns(df)
        df = self.calculate_trip_duration(df)
        df = self.clean_numeric_columns(df)
        df = self.clean_location_columns(df)
        df = self.clean_vendor_columns(df)
        df = self.remove_outliers(df)
        df = self.select_final_columns(df)
        
        final_rows = len(df)
        rows_removed = initial_rows - final_rows
        
        logger.info(f"Transformation complete: {final_rows:,} rows remaining "
                   f"({rows_removed:,} removed, {rows_removed/initial_rows*100:.1f}%)")
        
        return df
    
    def transform_dataframes(self, dataframes: List[pd.DataFrame]) -> List[pd.DataFrame]:
        """Transform multiple DataFrames.
        
        Args:
            dataframes: List of input DataFrames
            
        Returns:
            List of transformed DataFrames
        """
        logger.info(f"Transforming {len(dataframes)} DataFrames")
        
        transformed_dfs = []
        total_initial_rows = 0
        total_final_rows = 0
        
        for i, df in enumerate(dataframes):
            logger.info(f"Transforming DataFrame {i+1}/{len(dataframes)}")
            
            initial_rows = len(df)
            total_initial_rows += initial_rows
            
            transformed_df = self.transform_dataframe(df)
            
            final_rows = len(transformed_df)
            total_final_rows += final_rows
            
            transformed_dfs.append(transformed_df)
            
            logger.info(f"DataFrame {i+1}: {final_rows:,} rows remaining "
                       f"({initial_rows - final_rows:,} removed)")
        
        logger.info(f"All transformations complete: {total_final_rows:,} total rows remaining "
                   f"({total_initial_rows - total_final_rows:,} total removed, "
                   f"{(total_initial_rows - total_final_rows)/total_initial_rows*100:.1f}%)")
        
        return transformed_dfs
    
    def get_transformation_stats(self) -> dict:
        """Get transformation statistics.
        
        Returns:
            Dictionary with transformation stats
        """
        try:
            query = text("""
                SELECT 
                    COUNT(*) as total_trips,
                    AVG(trip_duration) as avg_duration,
                    AVG(trip_distance) as avg_distance,
                    AVG(total_amount) as avg_fare,
                    MIN(pickup_datetime) as earliest_trip,
                    MAX(pickup_datetime) as latest_trip
                FROM dw.fact_trips
            """)
            
            with self.engine.connect() as conn:
                result = conn.execute(query)
                stats = result.fetchone()
            
            return {
                'total_trips': stats[0] or 0,
                'avg_duration': float(stats[1]) if stats[1] else 0,
                'avg_distance': float(stats[2]) if stats[2] else 0,
                'avg_fare': float(stats[3]) if stats[3] else 0,
                'earliest_trip': stats[4],
                'latest_trip': stats[5]
            }
            
        except SQLAlchemyError as e:
            logger.error(f"Database error getting transformation stats: {e}")
            return {
                'total_trips': 0,
                'avg_duration': 0,
                'avg_distance': 0,
                'avg_fare': 0,
                'earliest_trip': None,
                'latest_trip': None
            }
