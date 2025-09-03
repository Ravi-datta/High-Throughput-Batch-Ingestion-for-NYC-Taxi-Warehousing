"""
Unit tests for the extract module.
"""

import pytest
import pandas as pd
from unittest.mock import Mock, patch, MagicMock
from datetime import datetime

from nyc_taxi_etl.extract import DataExtractor
from nyc_taxi_etl.utils import parse_date_range


class TestDataExtractor:
    """Test cases for DataExtractor class."""
    
    def setup_method(self):
        """Set up test fixtures."""
        self.mock_engine = Mock()
        self.extractor = DataExtractor(self.mock_engine)
    
    def test_get_file_url(self):
        """Test file URL generation."""
        url = self.extractor.get_file_url("2023-01")
        expected = "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2023-01.parquet"
        assert url == expected
    
    def test_get_file_url_invalid_format(self):
        """Test file URL generation with invalid date format."""
        with pytest.raises(ValueError, match="Invalid date format"):
            self.extractor.get_file_url("invalid-date")
    
    @patch('nyc_taxi_etl.extract.requests.get')
    def test_download_file_success(self, mock_get):
        """Test successful file download."""
        # Mock response
        mock_response = Mock()
        mock_response.headers = {'content-length': '1000'}
        mock_response.iter_content.return_value = [b'data']
        mock_response.raise_for_status.return_value = None
        mock_get.return_value = mock_response
        
        # Mock file operations
        with patch('builtins.open', create=True) as mock_open:
            mock_file = Mock()
            mock_open.return_value.__enter__.return_value = mock_file
            
            result = self.extractor.download_file("http://example.com", "/tmp/test.parquet")
            assert result is True
    
    @patch('nyc_taxi_etl.extract.requests.get')
    def test_download_file_failure(self, mock_get):
        """Test failed file download."""
        mock_get.side_effect = Exception("Download failed")
        
        result = self.extractor.download_file("http://example.com", "/tmp/test.parquet")
        assert result is False
    
    def test_is_file_processed(self):
        """Test checking if file is already processed."""
        # Mock database query result
        mock_result = Mock()
        mock_result.scalar.return_value = 1
        
        with patch.object(self.mock_engine, 'connect') as mock_connect:
            mock_conn = Mock()
            mock_conn.execute.return_value = mock_result
            mock_connect.return_value.__enter__.return_value = mock_conn
            
            result = self.extractor.is_file_processed("test.parquet", "checksum")
            assert result is True
    
    def test_mark_file_processed(self):
        """Test marking file as processed."""
        with patch.object(self.mock_engine, 'connect') as mock_connect:
            mock_conn = Mock()
            mock_connect.return_value.__enter__.return_value = mock_conn
            
            result = self.extractor.mark_file_processed("test.parquet", "checksum", 1000)
            assert result is True
    
    @patch('nyc_taxi_etl.extract.pd.read_parquet')
    def test_read_parquet_file_success(self, mock_read_parquet):
        """Test successful parquet file reading."""
        # Mock DataFrame
        mock_df = pd.DataFrame({'col1': [1, 2, 3], 'col2': ['a', 'b', 'c']})
        mock_read_parquet.return_value = [mock_df]
        
        result = self.extractor.read_parquet_file("/tmp/test.parquet")
        assert result is not None
        assert len(result) == 3
    
    @patch('nyc_taxi_etl.extract.pd.read_parquet')
    def test_read_parquet_file_empty(self, mock_read_parquet):
        """Test reading empty parquet file."""
        mock_read_parquet.return_value = []
        
        result = self.extractor.read_parquet_file("/tmp/test.parquet")
        assert result is None
    
    def test_get_extraction_stats(self):
        """Test getting extraction statistics."""
        # Mock database query result
        mock_result = Mock()
        mock_result.fetchone.return_value = (5, 10000, datetime.now(), datetime.now())
        
        with patch.object(self.mock_engine, 'connect') as mock_connect:
            mock_conn = Mock()
            mock_conn.execute.return_value = mock_result
            mock_connect.return_value.__enter__.return_value = mock_conn
            
            stats = self.extractor.get_extraction_stats()
            assert stats['total_files'] == 5
            assert stats['total_rows'] == 10000


class TestParseDateRange:
    """Test cases for parse_date_range utility function."""
    
    def test_single_month(self):
        """Test parsing single month."""
        result = parse_date_range("2023-01")
        assert result == ["2023-01"]
    
    def test_date_range(self):
        """Test parsing date range."""
        result = parse_date_range("2023-01..2023-03")
        assert result == ["2023-01", "2023-02", "2023-03"]
    
    def test_same_month_range(self):
        """Test parsing range with same start and end month."""
        result = parse_date_range("2023-01..2023-01")
        assert result == ["2023-01"]
    
    def test_cross_year_range(self):
        """Test parsing range that crosses year boundary."""
        result = parse_date_range("2022-12..2023-01")
        assert result == ["2022-12", "2023-01"]
