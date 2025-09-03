"""
Configuration management for NYC Taxi ETL pipeline.
"""

import os
from pathlib import Path
from typing import Optional
from dotenv import load_dotenv
import yaml

# Load environment variables
load_dotenv()


class Config:
    """Configuration class for the ETL pipeline."""
    
    def __init__(self, config_path: Optional[str] = None):
        """Initialize configuration.
        
        Args:
            config_path: Path to YAML config file (optional)
        """
        self.config_path = config_path
        self._config = {}
        
        if config_path and Path(config_path).exists():
            self._load_yaml_config(config_path)
    
    def _load_yaml_config(self, config_path: str):
        """Load configuration from YAML file."""
        with open(config_path, 'r') as f:
            self._config = yaml.safe_load(f)
    
    @property
    def database(self) -> dict:
        """Database configuration."""
        return {
            'host': self._config.get('database', {}).get('host') or os.getenv('DB_HOST', 'localhost'),
            'port': self._config.get('database', {}).get('port') or int(os.getenv('DB_PORT', '5432')),
            'name': self._config.get('database', {}).get('name') or os.getenv('DB_NAME', 'nyc_taxi'),
            'user': self._config.get('database', {}).get('user') or os.getenv('DB_USER', 'postgres'),
            'password': self._config.get('database', {}).get('password') or os.getenv('DB_PASSWORD', 'password'),
        }
    
    @property
    def etl(self) -> dict:
        """ETL configuration."""
        return {
            'chunk_size': self._config.get('etl', {}).get('chunk_size') or int(os.getenv('CHUNK_SIZE', '50000')),
            'base_url': self._config.get('etl', {}).get('base_url') or os.getenv('BASE_URL', 'https://d37ci6vzurychx.cloudfront.net/trip-data'),
            'max_workers': self._config.get('etl', {}).get('max_workers') or int(os.getenv('MAX_WORKERS', '4')),
            'timeout': self._config.get('etl', {}).get('timeout') or int(os.getenv('TIMEOUT', '300')),
        }
    
    @property
    def data_quality(self) -> dict:
        """Data quality configuration."""
        return {
            'min_trip_distance': self._config.get('data_quality', {}).get('min_trip_distance') or 0.01,
            'max_trip_distance': self._config.get('data_quality', {}).get('max_trip_distance') or 100.0,
            'min_fare_amount': self._config.get('data_quality', {}).get('min_fare_amount') or 0.0,
            'max_fare_amount': self._config.get('data_quality', {}).get('max_fare_amount') or 1000.0,
            'min_passenger_count': self._config.get('data_quality', {}).get('min_passenger_count') or 1,
            'max_passenger_count': self._config.get('data_quality', {}).get('max_passenger_count') or 10,
            'min_trip_duration': self._config.get('data_quality', {}).get('min_trip_duration') or 60,  # 1 minute
            'max_trip_duration': self._config.get('data_quality', {}).get('max_trip_duration') or 7200,  # 2 hours
        }
    
    @property
    def logging(self) -> dict:
        """Logging configuration."""
        return {
            'level': self._config.get('logging', {}).get('level') or os.getenv('LOG_LEVEL', 'INFO'),
            'format': self._config.get('logging', {}).get('format') or '%(asctime)s - %(name)s - %(levelname)s - %(message)s',
            'file': self._config.get('logging', {}).get('file') or os.getenv('LOG_FILE', 'nyc_taxi_etl.log'),
        }
    
    def get_database_url(self) -> str:
        """Get SQLAlchemy database URL."""
        db = self.database
        return f"postgresql://{db['user']}:{db['password']}@{db['host']}:{db['port']}/{db['name']}"
    
    def validate(self) -> bool:
        """Validate configuration."""
        required_env_vars = ['DB_HOST', 'DB_NAME', 'DB_USER', 'DB_PASSWORD']
        missing_vars = [var for var in required_env_vars if not os.getenv(var)]
        
        if missing_vars:
            print(f"Warning: Missing environment variables: {missing_vars}")
            print("Using default values.")
        
        return True


# Global configuration instance
config = Config()
