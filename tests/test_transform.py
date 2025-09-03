"""
Unit tests for the transform module.
"""

import pytest
import pandas as pd
from datetime import datetime, timedelta
from unittest.mock import Mock, patch

from nyc_taxi_etl.transform import DataTransformer


class TestDataTransformer:
    """Test cases for DataTransformer class."""
    
    def setup_method(self):
        """Set up test fixtures."""
        self.mock_engine = Mock()
        self.transformer = DataTransformer(self.mock_engine)
        
        # Sample test data
        self.sample_df = pd.DataFrame({
            'pickup_datetime': ['2023-01-01 10:00:00', '2023-01-01 11:00:00'],
            'dropoff_datetime': ['2023-01-01 10:30:00', '2023-01-01 11:30:00'],
            'trip_distance': [5.2, 3.1],
            'fare_amount': [15.50, 12.00],
            'total_amount': [18.50, 14.50],
            'passenger_count': [2, 1],
            'pickup_location_id': [1, 2],
            'dropoff_location_id': [3, 4],
            'vendor_id': [1, 2],
            'payment_type': [1, 2],
            'tip_amount': [2.00, 1.50]
        })
    
    def test_clean_datetime_columns(self):
        """Test datetime column cleaning."""
        result = self.transformer.clean_datetime_columns(self.sample_df.copy())
        
        assert pd.api.types.is_datetime64_any_dtype(result['pickup_datetime'])
        assert pd.api.types.is_datetime64_any_dtype(result['dropoff_datetime'])
        assert len(result) == 2  # No rows should be removed
    
    def test_clean_datetime_columns_with_invalid_dates(self):
        """Test datetime cleaning with invalid dates."""
        df_with_invalid = self.sample_df.copy()
        df_with_invalid.loc[0, 'pickup_datetime'] = 'invalid-date'
        
        result = self.transformer.clean_datetime_columns(df_with_invalid)
        assert len(result) == 1  # One row should be removed
    
    def test_calculate_trip_duration(self):
        """Test trip duration calculation."""
        df = self.sample_df.copy()
        df['pickup_datetime'] = pd.to_datetime(df['pickup_datetime'])
        df['dropoff_datetime'] = pd.to_datetime(df['dropoff_datetime'])
        
        result = self.transformer.calculate_trip_duration(df)
        
        assert 'trip_duration' in result.columns
        assert result['trip_duration'].iloc[0] == 1800  # 30 minutes in seconds
        assert result['trip_duration'].iloc[1] == 1800  # 30 minutes in seconds
    
    def test_calculate_trip_duration_negative(self):
        """Test trip duration with negative duration."""
        df = self.sample_df.copy()
        df['pickup_datetime'] = pd.to_datetime(df['pickup_datetime'])
        df['dropoff_datetime'] = pd.to_datetime(df['dropoff_datetime'])
        df.loc[0, 'dropoff_datetime'] = df.loc[0, 'pickup_datetime'] - timedelta(hours=1)
        
        result = self.transformer.calculate_trip_duration(df)
        assert len(result) == 1  # Row with negative duration should be removed
    
    def test_clean_numeric_columns(self):
        """Test numeric column cleaning."""
        result = self.transformer.clean_numeric_columns(self.sample_df.copy())
        
        assert pd.api.types.is_numeric_dtype(result['trip_distance'])
        assert pd.api.types.is_numeric_dtype(result['fare_amount'])
        assert pd.api.types.is_numeric_dtype(result['total_amount'])
        assert pd.api.types.is_numeric_dtype(result['passenger_count'])
        assert len(result) == 2  # All rows should be valid
    
    def test_clean_numeric_columns_with_outliers(self):
        """Test numeric cleaning with outliers."""
        df_with_outliers = self.sample_df.copy()
        df_with_outliers.loc[0, 'trip_distance'] = 200.0  # Outlier
        df_with_outliers.loc[0, 'fare_amount'] = 2000.0   # Outlier
        
        result = self.transformer.clean_numeric_columns(df_with_outliers)
        assert len(result) == 1  # One row should be removed
    
    def test_clean_location_columns(self):
        """Test location column cleaning."""
        result = self.transformer.clean_location_columns(self.sample_df.copy())
        
        assert pd.api.types.is_integer_dtype(result['pickup_location_id'])
        assert pd.api.types.is_integer_dtype(result['dropoff_location_id'])
        assert result['pickup_location_id'].iloc[0] == 1
        assert result['dropoff_location_id'].iloc[0] == 3
    
    def test_clean_location_columns_with_nulls(self):
        """Test location cleaning with null values."""
        df_with_nulls = self.sample_df.copy()
        df_with_nulls.loc[0, 'pickup_location_id'] = None
        
        result = self.transformer.clean_location_columns(df_with_nulls)
        assert result['pickup_location_id'].iloc[0] == 0  # Should be filled with 0
    
    def test_clean_vendor_columns(self):
        """Test vendor column cleaning."""
        result = self.transformer.clean_vendor_columns(self.sample_df.copy())
        
        assert pd.api.types.is_integer_dtype(result['vendor_id'])
        assert pd.api.types.is_integer_dtype(result['payment_type'])
        assert result['vendor_id'].iloc[0] == 1
        assert result['payment_type'].iloc[0] == 1
    
    def test_remove_outliers(self):
        """Test outlier removal."""
        df = self.sample_df.copy()
        df['pickup_datetime'] = pd.to_datetime(df['pickup_datetime'])
        df['dropoff_datetime'] = pd.to_datetime(df['dropoff_datetime'])
        df['trip_duration'] = [1800, 3600]  # 30 min, 1 hour
        
        result = self.transformer.remove_outliers(df)
        assert len(result) == 2  # All rows should be valid
    
    def test_remove_outliers_with_extreme_values(self):
        """Test outlier removal with extreme values."""
        df = self.sample_df.copy()
        df['pickup_datetime'] = pd.to_datetime(df['pickup_datetime'])
        df['dropoff_datetime'] = pd.to_datetime(df['dropoff_datetime'])
        df['trip_duration'] = [30, 3600]  # 30 seconds (too short), 1 hour (valid)
        
        result = self.transformer.remove_outliers(df)
        assert len(result) == 1  # Row with 30-second trip should be removed
    
    def test_select_final_columns(self):
        """Test final column selection."""
        result = self.transformer.select_final_columns(self.sample_df.copy())
        
        expected_columns = [
            'pickup_datetime', 'dropoff_datetime', 'trip_duration',
            'pickup_zone_id', 'dropoff_zone_id', 'passenger_count',
            'trip_distance', 'fare_amount', 'tip_amount', 'total_amount',
            'payment_type', 'vendor_id', 'file_checksum', 'processed_at'
        ]
        
        # Check that all expected columns are present (some may be missing from input)
        for col in result.columns:
            assert col in expected_columns
    
    def test_transform_dataframe(self):
        """Test complete dataframe transformation."""
        result = self.transformer.transform_dataframe(self.sample_df.copy())
        
        # Check that transformation was applied
        assert 'trip_duration' in result.columns
        assert pd.api.types.is_datetime64_any_dtype(result['pickup_datetime'])
        assert pd.api.types.is_datetime64_any_dtype(result['dropoff_datetime'])
        assert pd.api.types.is_numeric_dtype(result['trip_distance'])
        assert pd.api.types.is_numeric_dtype(result['fare_amount'])
    
    def test_transform_dataframes(self):
        """Test transformation of multiple dataframes."""
        df1 = self.sample_df.copy()
        df2 = self.sample_df.copy()
        
        result = self.transformer.transform_dataframes([df1, df2])
        
        assert len(result) == 2
        assert len(result[0]) == 2
        assert len(result[1]) == 2
    
    def test_get_transformation_stats(self):
        """Test getting transformation statistics."""
        # Mock database query result
        mock_result = Mock()
        mock_result.fetchone.return_value = (1000, 1800.0, 5.5, 25.0, datetime.now(), datetime.now())
        
        with patch.object(self.mock_engine, 'connect') as mock_connect:
            mock_conn = Mock()
            mock_conn.execute.return_value = mock_result
            mock_connect.return_value.__enter__.return_value = mock_conn
            
            stats = self.transformer.get_transformation_stats()
            assert stats['total_trips'] == 1000
            assert stats['avg_duration'] == 1800.0
            assert stats['avg_distance'] == 5.5
            assert stats['avg_fare'] == 25.0
