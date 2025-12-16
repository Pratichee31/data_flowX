"""
DataFlowX Configuration Module

Central configuration for database connections, S3 settings, batch sizes,
validation thresholds, and other pipeline parameters.
"""

import os
from dataclasses import dataclass, field
from typing import Optional


@dataclass
class S3Config:
    """S3/MinIO configuration settings."""
    endpoint_url: str = field(default_factory=lambda: os.getenv("S3_ENDPOINT_URL", "http://minio:9000"))
    access_key: str = field(default_factory=lambda: os.getenv("AWS_ACCESS_KEY_ID", "minioadmin"))
    secret_key: str = field(default_factory=lambda: os.getenv("AWS_SECRET_ACCESS_KEY", "minioadmin"))
    bucket_name: str = field(default_factory=lambda: os.getenv("S3_BUCKET_NAME", "dataflowx"))
    region: str = field(default_factory=lambda: os.getenv("AWS_REGION", "us-east-1"))
    
    # S3 path prefixes
    raw_iot_prefix: str = "raw/iot"
    raw_business_prefix: str = "raw/business"
    processed_prefix: str = "processed"
    validation_reports_prefix: str = "validation_reports"


@dataclass
class DatabaseConfig:
    """PostgreSQL database configuration."""
    host: str = field(default_factory=lambda: os.getenv("POSTGRES_HOST", "postgres"))
    port: int = field(default_factory=lambda: int(os.getenv("POSTGRES_PORT", "5432")))
    database: str = field(default_factory=lambda: os.getenv("POSTGRES_DB", "dataflowx"))
    user: str = field(default_factory=lambda: os.getenv("POSTGRES_USER", "dataflowx"))
    password: str = field(default_factory=lambda: os.getenv("POSTGRES_PASSWORD", "dataflowx123"))
    
    @property
    def connection_string(self) -> str:
        """Get SQLAlchemy connection string."""
        return f"postgresql://{self.user}:{self.password}@{self.host}:{self.port}/{self.database}"
    
    @property
    def jdbc_url(self) -> str:
        """Get JDBC connection URL for PySpark."""
        return f"jdbc:postgresql://{self.host}:{self.port}/{self.database}"


@dataclass
class BatchConfig:
    """Batch processing configuration for data generation and ETL."""
    # IoT data generation settings
    iot_devices_count: int = field(default_factory=lambda: int(os.getenv("IOT_DEVICES_COUNT", "1000")))
    iot_records_per_batch: int = field(default_factory=lambda: int(os.getenv("IOT_RECORDS_PER_BATCH", "10000")))
    iot_batches_per_hour: int = field(default_factory=lambda: int(os.getenv("IOT_BATCHES_PER_HOUR", "6")))
    
    # Business data generation settings
    business_records_per_batch: int = field(default_factory=lambda: int(os.getenv("BUSINESS_RECORDS_PER_BATCH", "5000")))
    business_batches_per_hour: int = field(default_factory=lambda: int(os.getenv("BUSINESS_BATCHES_PER_HOUR", "4")))
    
    # Anomaly injection rates (percentage)
    iot_anomaly_rate: float = field(default_factory=lambda: float(os.getenv("IOT_ANOMALY_RATE", "0.05")))
    business_anomaly_rate: float = field(default_factory=lambda: float(os.getenv("BUSINESS_ANOMALY_RATE", "0.03")))
    
    @property
    def estimated_daily_iot_records(self) -> int:
        """Calculate estimated daily IoT records."""
        return self.iot_records_per_batch * self.iot_batches_per_hour * 24
    
    @property
    def estimated_daily_business_records(self) -> int:
        """Calculate estimated daily business records."""
        return self.business_records_per_batch * self.business_batches_per_hour * 24


@dataclass
class ValidationConfig:
    """Data validation thresholds and settings."""
    # Temperature validation (Celsius)
    temp_min: float = -40.0
    temp_max: float = 85.0
    temp_warning_min: float = -20.0
    temp_warning_max: float = 60.0
    
    # Humidity validation (percentage)
    humidity_min: float = 0.0
    humidity_max: float = 100.0
    
    # Battery level validation (percentage)
    battery_min: float = 0.0
    battery_max: float = 100.0
    
    # Order amount validation (USD)
    order_amount_min: float = 0.01
    order_amount_max: float = 100000.0
    
    # Null threshold (percentage of nulls allowed)
    null_threshold: float = 0.05
    
    # Minimum row count per batch
    min_row_count: int = 100
    
    # Z-score threshold for outlier detection
    zscore_threshold: float = 3.0


@dataclass
class SparkConfig:
    """PySpark configuration settings."""
    app_name: str = "DataFlowX-ETL"
    master: str = field(default_factory=lambda: os.getenv("SPARK_MASTER", "local[*]"))
    executor_memory: str = field(default_factory=lambda: os.getenv("SPARK_EXECUTOR_MEMORY", "2g"))
    driver_memory: str = field(default_factory=lambda: os.getenv("SPARK_DRIVER_MEMORY", "2g"))


@dataclass
class AirflowConfig:
    """Airflow-specific configuration."""
    dag_id: str = "dataflowx_main_dag"
    schedule_interval: str = "@hourly"
    max_retries: int = 3
    retry_delay_minutes: int = 5
    catchup: bool = False


# Global configuration instances
s3_config = S3Config()
db_config = DatabaseConfig()
batch_config = BatchConfig()
validation_config = ValidationConfig()
spark_config = SparkConfig()
airflow_config = AirflowConfig()


def get_config_summary() -> dict:
    """Get a summary of all configuration values for logging/debugging."""
    return {
        "s3": {
            "endpoint_url": s3_config.endpoint_url,
            "bucket_name": s3_config.bucket_name,
            "region": s3_config.region,
        },
        "database": {
            "host": db_config.host,
            "port": db_config.port,
            "database": db_config.database,
        },
        "batch": {
            "iot_devices_count": batch_config.iot_devices_count,
            "iot_records_per_batch": batch_config.iot_records_per_batch,
            "estimated_daily_iot_records": batch_config.estimated_daily_iot_records,
            "estimated_daily_business_records": batch_config.estimated_daily_business_records,
        },
        "validation": {
            "temp_range": f"{validation_config.temp_min} to {validation_config.temp_max}",
            "null_threshold": validation_config.null_threshold,
            "zscore_threshold": validation_config.zscore_threshold,
        },
    }
