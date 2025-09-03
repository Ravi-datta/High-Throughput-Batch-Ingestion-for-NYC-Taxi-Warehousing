"""
Data extraction module for NYC Taxi ETL pipeline.
"""

import os
import requests
import tempfile
from pathlib import Path
from typing import List, Optional, Tuple
import pandas as pd
from sqlalchemy import create_engine, text
from sqlalchemy.exc import SQLAlchemyError

from .config import config
from .utils import (
    setup_logging,
    calculate_checksum,
    parse_date_range,
    create_progress_bar,
    ensure_directory,
    format_file_size,
    get_file_info,
    validate_date_format,
)


logger = setup_logging(__name__)


class DataExtractor:
    """Data extraction class for NYC Taxi data."""
    
    def __init__(self, engine=None):
        """Initialize data extractor.
        
        Args:
            engine: SQLAlchemy engine (optional)
        """
        self.engine = engine or create_engine(config.get_database_url())
        self.base_url = config.etl['base_url']
        self.chunk_size = config.etl['chunk_size']
        self.timeout = config.etl['timeout']
        
    def download_file(self, url: str, local_path: str) -> bool:
        """Download file from URL to local path.
        
        Args:
            url: Source URL
            local_path: Local file path
            
        Returns:
            True if successful, False otherwise
        """
        try:
            logger.info(f"Downloading {url} to {local_path}")
            
            response = requests.get(url, stream=True, timeout=self.timeout)
            response.raise_for_status()
            
            total_size = int(response.headers.get('content-length', 0))
            
            with open(local_path, 'wb') as f:
                with create_progress_bar(total_size, f"Downloading {Path(local_path).name}"):
                    for chunk in response.iter_content(chunk_size=8192):
                        if chunk:
                            f.write(chunk)
            
            file_size = Path(local_path).stat().st_size
            logger.info(f"Downloaded {format_file_size(file_size)} to {local_path}")
            return True
            
        except requests.RequestException as e:
            logger.error(f"Failed to download {url}: {e}")
            return False
        except Exception as e:
            logger.error(f"Unexpected error downloading {url}: {e}")
            return False
    
    def get_file_url(self, month: str) -> str:
        """Get file URL for a specific month.
        
        Args:
            month: Month in YYYY-MM format
            
        Returns:
            File URL
        """
        if not validate_date_format(month):
            raise ValueError(f"Invalid date format: {month}. Expected YYYY-MM")
        
        filename = f"yellow_tripdata_{month}.parquet"
        return f"{self.base_url}/{filename}"
    
    def is_file_processed(self, filename: str, checksum: str) -> bool:
        """Check if file has already been processed.
        
        Args:
            filename: Name of the file
            checksum: File checksum
            
        Returns:
            True if already processed, False otherwise
        """
        try:
            query = text("""
                SELECT COUNT(*) FROM staging.processed_files 
                WHERE filename = :filename AND checksum = :checksum
            """)
            
            with self.engine.connect() as conn:
                result = conn.execute(query, {"filename": filename, "checksum": checksum})
                count = result.scalar()
                
            return count > 0
            
        except SQLAlchemyError as e:
            logger.error(f"Database error checking processed file: {e}")
            return False
    
    def mark_file_processed(self, filename: str, checksum: str, rows_processed: int) -> bool:
        """Mark file as processed in database.
        
        Args:
            filename: Name of the file
            checksum: File checksum
            rows_processed: Number of rows processed
            
        Returns:
            True if successful, False otherwise
        """
        try:
            query = text("""
                INSERT INTO staging.processed_files (filename, checksum, rows_processed)
                VALUES (:filename, :checksum, :rows_processed)
                ON CONFLICT (filename) DO UPDATE SET
                    checksum = EXCLUDED.checksum,
                    rows_processed = EXCLUDED.rows_processed,
                    processed_at = CURRENT_TIMESTAMP
            """)
            
            with self.engine.connect() as conn:
                conn.execute(query, {
                    "filename": filename,
                    "checksum": checksum,
                    "rows_processed": rows_processed
                })
                conn.commit()
            
            return True
            
        except SQLAlchemyError as e:
            logger.error(f"Database error marking file processed: {e}")
            return False
    
    def read_parquet_file(self, file_path: str) -> Optional[pd.DataFrame]:
        """Read parquet file into DataFrame.
        
        Args:
            file_path: Path to parquet file
            
        Returns:
            DataFrame or None if error
        """
        try:
            logger.info(f"Reading parquet file: {file_path}")
            
            # Read in chunks to handle large files
            chunks = []
            for chunk in pd.read_parquet(file_path, engine='pyarrow'):
                chunks.append(chunk)
            
            if chunks:
                df = pd.concat(chunks, ignore_index=True)
                logger.info(f"Read {len(df):,} rows from {file_path}")
                return df
            else:
                logger.warning(f"No data found in {file_path}")
                return None
                
        except Exception as e:
            logger.error(f"Error reading parquet file {file_path}: {e}")
            return None
    
    def extract_month(self, month: str, temp_dir: Optional[str] = None) -> Optional[pd.DataFrame]:
        """Extract data for a specific month.
        
        Args:
            month: Month in YYYY-MM format
            temp_dir: Temporary directory for downloads
            
        Returns:
            DataFrame or None if error
        """
        try:
            # Get file URL
            url = self.get_file_url(month)
            filename = f"yellow_tripdata_{month}.parquet"
            
            # Check if already processed
            if self.is_file_processed(filename, ""):  # We'll get checksum after download
                logger.info(f"File {filename} already processed, skipping")
                return None
            
            # Download file
            if temp_dir is None:
                temp_dir = tempfile.gettempdir()
            
            ensure_directory(temp_dir)
            local_path = Path(temp_dir) / filename
            
            if not self.download_file(url, str(local_path)):
                return None
            
            # Calculate checksum
            checksum = calculate_checksum(str(local_path))
            
            # Check if already processed with this checksum
            if self.is_file_processed(filename, checksum):
                logger.info(f"File {filename} with checksum {checksum} already processed")
                os.remove(local_path)
                return None
            
            # Read data
            df = self.read_parquet_file(str(local_path))
            
            if df is not None:
                # Add metadata
                df['file_checksum'] = checksum
                df['processed_at'] = pd.Timestamp.now()
                
                # Mark as processed
                self.mark_file_processed(filename, checksum, len(df))
            
            # Clean up
            os.remove(local_path)
            
            return df
            
        except Exception as e:
            logger.error(f"Error extracting month {month}: {e}")
            return None
    
    def extract_date_range(self, date_range: str, temp_dir: Optional[str] = None) -> List[pd.DataFrame]:
        """Extract data for a date range.
        
        Args:
            date_range: Date range in format "YYYY-MM..YYYY-MM" or "YYYY-MM"
            temp_dir: Temporary directory for downloads
            
        Returns:
            List of DataFrames
        """
        months = parse_date_range(date_range)
        logger.info(f"Extracting data for months: {months}")
        
        dataframes = []
        
        for month in months:
            logger.info(f"Processing month: {month}")
            df = self.extract_month(month, temp_dir)
            
            if df is not None:
                dataframes.append(df)
                logger.info(f"Successfully extracted {len(df):,} rows for {month}")
            else:
                logger.warning(f"Failed to extract data for {month}")
        
        total_rows = sum(len(df) for df in dataframes)
        logger.info(f"Total rows extracted: {total_rows:,}")
        
        return dataframes
    
    def get_extraction_stats(self) -> dict:
        """Get extraction statistics.
        
        Returns:
            Dictionary with extraction stats
        """
        try:
            query = text("""
                SELECT 
                    COUNT(*) as total_files,
                    SUM(rows_processed) as total_rows,
                    MIN(processed_at) as first_processed,
                    MAX(processed_at) as last_processed
                FROM staging.processed_files
            """)
            
            with self.engine.connect() as conn:
                result = conn.execute(query)
                stats = result.fetchone()
            
            return {
                'total_files': stats[0] or 0,
                'total_rows': stats[1] or 0,
                'first_processed': stats[2],
                'last_processed': stats[3]
            }
            
        except SQLAlchemyError as e:
            logger.error(f"Database error getting extraction stats: {e}")
            return {
                'total_files': 0,
                'total_rows': 0,
                'first_processed': None,
                'last_processed': None
            }
