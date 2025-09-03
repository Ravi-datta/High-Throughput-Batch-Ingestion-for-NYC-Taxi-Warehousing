"""
Utility functions for NYC Taxi ETL pipeline.
"""

import hashlib
import logging
from datetime import datetime, timedelta
from pathlib import Path
from typing import List, Optional, Tuple
import pandas as pd
from tqdm import tqdm


def setup_logging(name: str, level: str = "INFO") -> logging.Logger:
    """Setup logging configuration.
    
    Args:
        name: Logger name
        level: Logging level
        
    Returns:
        Configured logger
    """
    logger = logging.getLogger(name)
    logger.setLevel(getattr(logging, level.upper()))
    
    if not logger.handlers:
        handler = logging.StreamHandler()
        formatter = logging.Formatter(
            '%(asctime)s - %(name)s - %(levelname)s - %(message)s'
        )
        handler.setFormatter(formatter)
        logger.addHandler(handler)
    
    return logger


def calculate_checksum(file_path: str) -> str:
    """Calculate SHA256 checksum of a file.
    
    Args:
        file_path: Path to the file
        
    Returns:
        SHA256 checksum
    """
    sha256_hash = hashlib.sha256()
    with open(file_path, "rb") as f:
        for chunk in iter(lambda: f.read(4096), b""):
            sha256_hash.update(chunk)
    return sha256_hash.hexdigest()


def parse_date_range(date_range: str) -> List[str]:
    """Parse date range string into list of months.
    
    Args:
        date_range: Date range in format "YYYY-MM..YYYY-MM" or "YYYY-MM"
        
    Returns:
        List of month strings in YYYY-MM format
        
    Examples:
        >>> parse_date_range("2023-01..2023-03")
        ['2023-01', '2023-02', '2023-03']
        >>> parse_date_range("2023-01")
        ['2023-01']
    """
    if ".." in date_range:
        start, end = date_range.split("..")
        start_date = datetime.strptime(start, "%Y-%m")
        end_date = datetime.strptime(end, "%Y-%m")
        
        months = []
        current_date = start_date
        while current_date <= end_date:
            months.append(current_date.strftime("%Y-%m"))
            current_date = (current_date.replace(day=1) + timedelta(days=32)).replace(day=1)
        
        return months
    else:
        return [date_range]


def create_progress_bar(total: int, desc: str) -> tqdm:
    """Create a progress bar.
    
    Args:
        total: Total number of items
        desc: Description for the progress bar
        
    Returns:
        tqdm progress bar
    """
    return tqdm(total=total, desc=desc, unit="items")


def ensure_directory(path: str) -> Path:
    """Ensure directory exists, create if it doesn't.
    
    Args:
        path: Directory path
        
    Returns:
        Path object
    """
    directory = Path(path)
    directory.mkdir(parents=True, exist_ok=True)
    return directory


def format_file_size(size_bytes: int) -> str:
    """Format file size in human readable format.
    
    Args:
        size_bytes: Size in bytes
        
    Returns:
        Formatted size string
    """
    if size_bytes == 0:
        return "0B"
    
    size_names = ["B", "KB", "MB", "GB", "TB"]
    i = 0
    while size_bytes >= 1024 and i < len(size_names) - 1:
        size_bytes /= 1024.0
        i += 1
    
    return f"{size_bytes:.1f}{size_names[i]}"


def validate_date_format(date_str: str) -> bool:
    """Validate date string format.
    
    Args:
        date_str: Date string in YYYY-MM format
        
    Returns:
        True if valid, False otherwise
    """
    try:
        datetime.strptime(date_str, "%Y-%m")
        return True
    except ValueError:
        return False


def get_file_info(file_path: str) -> Tuple[str, int, str]:
    """Get file information.
    
    Args:
        file_path: Path to the file
        
    Returns:
        Tuple of (filename, size, checksum)
    """
    path = Path(file_path)
    if not path.exists():
        raise FileNotFoundError(f"File not found: {file_path}")
    
    filename = path.name
    size = path.stat().st_size
    checksum = calculate_checksum(str(path))
    
    return filename, size, checksum


def chunk_dataframe(df: pd.DataFrame, chunk_size: int) -> List[pd.DataFrame]:
    """Split dataframe into chunks.
    
    Args:
        df: Input dataframe
        chunk_size: Size of each chunk
        
    Returns:
        List of dataframe chunks
    """
    return [df[i:i + chunk_size] for i in range(0, len(df), chunk_size)]


def safe_divide(numerator: float, denominator: float, default: float = 0.0) -> float:
    """Safely divide two numbers, return default if denominator is zero.
    
    Args:
        numerator: Numerator
        denominator: Denominator
        default: Default value if division by zero
        
    Returns:
        Result of division or default value
    """
    try:
        return numerator / denominator if denominator != 0 else default
    except (TypeError, ZeroDivisionError):
        return default


def format_duration(seconds: int) -> str:
    """Format duration in seconds to human readable string.
    
    Args:
        seconds: Duration in seconds
        
    Returns:
        Formatted duration string
    """
    if seconds < 60:
        return f"{seconds}s"
    elif seconds < 3600:
        minutes = seconds // 60
        remaining_seconds = seconds % 60
        return f"{minutes}m {remaining_seconds}s"
    else:
        hours = seconds // 3600
        minutes = (seconds % 3600) // 60
        remaining_seconds = seconds % 60
        return f"{hours}h {minutes}m {remaining_seconds}s"
