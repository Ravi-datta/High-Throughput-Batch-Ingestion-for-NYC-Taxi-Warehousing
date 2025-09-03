"""
Unit tests for the load module.
"""

import pytest
import pandas as pd
from unittest.mock import Mock, patch, MagicMock
from datetime import datetime

from nyc_taxi_etl.load import DataLoader


class TestDataLoader:
    """Test cases for DataLoader class."""
    
    def setup_method(self):
        """Set up test fixtures."""
        self.mock_engine = Mock()
        self.loader = DataLoader(self.mock_engine)
        
        # Sample test data
        self.sample_df = pd.DataFrame({
            'pickup_datetime': [datetime.now(), datetime.now()],
            'dropoff_datetime': [datetime.now(), datetime.now()],
            'trip_duration': [1800, 3600],
            'pickup_zone_id': [1, 2],
            'dropoff_zone_id': [3, 4],
            'passenger_count': [2, 1],
            'trip_distance': [5.2, 3.1],
            'fare_amount': [15.50, 12.00],
            'tip_amount': [2.00, 1.50],
            'total_amount': [18.50, 14.50],
            'payment_type': [1, 2],
            'vendor_id': [1, 2]
        })
    
    @patch('nyc_taxi_etl.load.io.StringIO')
    def test_load_to_staging_success(self, mock_stringio):
        """Test successful loading to staging table."""
        # Mock StringIO
        mock_output = Mock()
        mock_stringio.return_value = mock_output
        
        # Mock database connection
        mock_cursor = Mock()
        mock_conn = Mock()
        mock_conn.cursor.return_value.__enter__.return_value = mock_cursor
        
        with patch.object(self.mock_engine, 'raw_connection') as mock_raw_conn:
            mock_raw_conn.return_value.__enter__.return_value = mock_conn
            
            result = self.loader.load_to_staging(self.sample_df)
            assert result is True
    
    @patch('nyc_taxi_etl.load.io.StringIO')
    def test_load_to_staging_failure(self, mock_stringio):
        """Test failed loading to staging table."""
        # Mock StringIO
        mock_output = Mock()
        mock_stringio.return_value = mock_output
        
        # Mock database connection that raises an exception
        with patch.object(self.mock_engine, 'raw_connection') as mock_raw_conn:
            mock_raw_conn.side_effect = Exception("Database error")
            
            result = self.loader.load_to_staging(self.sample_df)
            assert result is False
    
    @patch('nyc_taxi_etl.load.io.StringIO')
    def test_load_to_fact_table_success(self, mock_stringio):
        """Test successful loading to fact table."""
        # Mock StringIO
        mock_output = Mock()
        mock_stringio.return_value = mock_output
        
        # Mock database connection
        mock_cursor = Mock()
        mock_conn = Mock()
        mock_conn.cursor.return_value.__enter__.return_value = mock_cursor
        
        with patch.object(self.mock_engine, 'raw_connection') as mock_raw_conn:
            mock_raw_conn.return_value.__enter__.return_value = mock_conn
            
            result = self.loader.load_to_fact_table(self.sample_df)
            assert result is True
    
    @patch('nyc_taxi_etl.load.io.StringIO')
    def test_load_to_fact_table_failure(self, mock_stringio):
        """Test failed loading to fact table."""
        # Mock StringIO
        mock_output = Mock()
        mock_stringio.return_value = mock_output
        
        # Mock database connection that raises an exception
        with patch.object(self.mock_engine, 'raw_connection') as mock_raw_conn:
            mock_raw_conn.side_effect = Exception("Database error")
            
            result = self.loader.load_to_fact_table(self.sample_df)
            assert result is False
    
    @patch('nyc_taxi_etl.load.io.StringIO')
    def test_load_dataframes_success(self, mock_stringio):
        """Test successful loading of multiple dataframes."""
        # Mock StringIO
        mock_output = Mock()
        mock_stringio.return_value = mock_output
        
        # Mock database connection
        mock_cursor = Mock()
        mock_conn = Mock()
        mock_conn.cursor.return_value.__enter__.return_value = mock_cursor
        
        with patch.object(self.mock_engine, 'raw_connection') as mock_raw_conn:
            mock_raw_conn.return_value.__enter__.return_value = mock_conn
            
            dataframes = [self.sample_df, self.sample_df]
            result = self.loader.load_dataframes(dataframes)
            assert result is True
    
    @patch('nyc_taxi_etl.load.io.StringIO')
    def test_load_dataframes_staging_failure(self, mock_stringio):
        """Test loading dataframes with staging failure."""
        # Mock StringIO
        mock_output = Mock()
        mock_stringio.return_value = mock_output
        
        # Mock database connection that fails for staging
        mock_cursor = Mock()
        mock_conn = Mock()
        mock_conn.cursor.return_value.__enter__.return_value = mock_cursor
        
        with patch.object(self.mock_engine, 'raw_connection') as mock_raw_conn:
            # First call succeeds (staging), second call fails
            mock_raw_conn.side_effect = [mock_conn, Exception("Database error")]
            
            dataframes = [self.sample_df]
            result = self.loader.load_dataframes(dataframes)
            assert result is False
    
    def test_clear_staging_table_success(self):
        """Test successful clearing of staging table."""
        # Mock database connection
        mock_conn = Mock()
        mock_result = Mock()
        mock_result.rowcount = 100
        
        with patch.object(self.mock_engine, 'connect') as mock_connect:
            mock_conn.execute.return_value = mock_result
            mock_connect.return_value.__enter__.return_value = mock_conn
            
            result = self.loader.clear_staging_table()
            assert result is True
    
    def test_clear_staging_table_failure(self):
        """Test failed clearing of staging table."""
        # Mock database connection that raises an exception
        with patch.object(self.mock_engine, 'connect') as mock_connect:
            mock_connect.side_effect = Exception("Database error")
            
            result = self.loader.clear_staging_table()
            assert result is False
    
    def test_get_loading_stats_success(self):
        """Test successful retrieval of loading statistics."""
        # Mock database query results
        mock_staging_result = Mock()
        mock_staging_result.scalar.return_value = 1000
        
        mock_fact_result = Mock()
        mock_fact_result.scalar.return_value = 2000
        
        with patch.object(self.mock_engine, 'connect') as mock_connect:
            mock_conn = Mock()
            # First call returns staging count, second call returns fact count
            mock_conn.execute.side_effect = [mock_staging_result, mock_fact_result]
            mock_connect.return_value.__enter__.return_value = mock_conn
            
            stats = self.loader.get_loading_stats()
            assert stats['staging_rows'] == 1000
            assert stats['fact_rows'] == 2000
            assert stats['total_rows'] == 3000
    
    def test_get_loading_stats_failure(self):
        """Test failed retrieval of loading statistics."""
        # Mock database connection that raises an exception
        with patch.object(self.mock_engine, 'connect') as mock_connect:
            mock_connect.side_effect = Exception("Database error")
            
            stats = self.loader.get_loading_stats()
            assert stats['staging_rows'] == 0
            assert stats['fact_rows'] == 0
            assert stats['total_rows'] == 0
    
    def test_create_indexes_success(self):
        """Test successful creation of indexes."""
        # Mock database connection
        mock_conn = Mock()
        
        with patch.object(self.mock_engine, 'connect') as mock_connect:
            mock_connect.return_value.__enter__.return_value = mock_conn
            
            result = self.loader.create_indexes()
            assert result is True
    
    def test_create_indexes_failure(self):
        """Test failed creation of indexes."""
        # Mock database connection that raises an exception
        with patch.object(self.mock_engine, 'connect') as mock_connect:
            mock_connect.side_effect = Exception("Database error")
            
            result = self.loader.create_indexes()
            assert result is False
    
    def test_vacuum_tables_success(self):
        """Test successful vacuuming of tables."""
        # Mock database connection
        mock_conn = Mock()
        
        with patch.object(self.mock_engine, 'connect') as mock_connect:
            mock_connect.return_value.__enter__.return_value = mock_conn
            
            result = self.loader.vacuum_tables()
            assert result is True
    
    def test_vacuum_tables_failure(self):
        """Test failed vacuuming of tables."""
        # Mock database connection that raises an exception
        with patch.object(self.mock_engine, 'connect') as mock_connect:
            mock_connect.side_effect = Exception("Database error")
            
            result = self.loader.vacuum_tables()
            assert result is False
    
    def test_load_to_staging_missing_columns(self):
        """Test loading to staging with missing columns."""
        # Create DataFrame with missing columns
        incomplete_df = pd.DataFrame({
            'pickup_datetime': [datetime.now()],
            'dropoff_datetime': [datetime.now()],
            'trip_distance': [5.2]
        })
        
        # Mock database connection
        mock_cursor = Mock()
        mock_conn = Mock()
        mock_conn.cursor.return_value.__enter__.return_value = mock_cursor
        
        with patch('nyc_taxi_etl.load.io.StringIO') as mock_stringio:
            mock_output = Mock()
            mock_stringio.return_value = mock_output
            
            with patch.object(self.mock_engine, 'raw_connection') as mock_raw_conn:
                mock_raw_conn.return_value.__enter__.return_value = mock_conn
                
                result = self.loader.load_to_staging(incomplete_df)
                assert result is True
    
    def test_load_to_fact_table_missing_columns(self):
        """Test loading to fact table with missing columns."""
        # Create DataFrame with missing columns
        incomplete_df = pd.DataFrame({
            'pickup_datetime': [datetime.now()],
            'dropoff_datetime': [datetime.now()],
            'trip_distance': [5.2]
        })
        
        # Mock database connection
        mock_cursor = Mock()
        mock_conn = Mock()
        mock_conn.cursor.return_value.__enter__.return_value = mock_cursor
        
        with patch('nyc_taxi_etl.load.io.StringIO') as mock_stringio:
            mock_output = Mock()
            mock_stringio.return_value = mock_output
            
            with patch.object(self.mock_engine, 'raw_connection') as mock_raw_conn:
                mock_raw_conn.return_value.__enter__.return_value = mock_conn
                
                result = self.loader.load_to_fact_table(incomplete_df)
                assert result is True
