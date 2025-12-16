"""
Database Utilities

Provides a client for interacting with PostgreSQL database for the data warehouse.
Handles table creation, data loading, and query execution.
"""

import logging
from datetime import datetime
from typing import Any, Dict, List, Optional, Union
from contextlib import contextmanager

import pandas as pd
from sqlalchemy import create_engine, text, MetaData, Table, Column, inspect
from sqlalchemy import String, Float, Integer, DateTime, Boolean, Text
from sqlalchemy.engine import Engine
from sqlalchemy.exc import SQLAlchemyError

from dataflowx.config import db_config

logger = logging.getLogger(__name__)


# SQL for creating data warehouse tables
CREATE_TABLES_SQL = """
-- Dimension: Devices
CREATE TABLE IF NOT EXISTS dim_device (
    device_id VARCHAR(50) PRIMARY KEY,
    device_type VARCHAR(50),
    base_latitude FLOAT,
    base_longitude FLOAT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Dimension: Customers
CREATE TABLE IF NOT EXISTS dim_customer (
    customer_id VARCHAR(50) PRIMARY KEY,
    email VARCHAR(255),
    country VARCHAR(10),
    segment VARCHAR(50),
    lifetime_value FLOAT,
    created_at TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Fact: IoT Readings
CREATE TABLE IF NOT EXISTS fact_iot_readings (
    reading_id VARCHAR(50) PRIMARY KEY,
    device_id VARCHAR(50) REFERENCES dim_device(device_id),
    timestamp TIMESTAMP NOT NULL,
    temperature FLOAT,
    humidity FLOAT,
    battery_level FLOAT,
    latitude FLOAT,
    longitude FLOAT,
    status VARCHAR(50),
    ingestion_time TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    batch_id VARCHAR(50),
    is_valid BOOLEAN DEFAULT TRUE
);

-- Fact: Orders
CREATE TABLE IF NOT EXISTS fact_orders (
    order_id VARCHAR(50) PRIMARY KEY,
    customer_id VARCHAR(50) REFERENCES dim_customer(customer_id),
    device_id VARCHAR(50),
    order_amount FLOAT,
    currency VARCHAR(10),
    created_at TIMESTAMP,
    updated_at TIMESTAMP,
    status VARCHAR(50),
    payment_method VARCHAR(50),
    shipping_country VARCHAR(10),
    items_count INTEGER,
    discount_applied FLOAT,
    ingestion_time TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    batch_id VARCHAR(50),
    is_valid BOOLEAN DEFAULT TRUE
);

-- Metrics: Pipeline Metrics
CREATE TABLE IF NOT EXISTS pipeline_metrics (
    id SERIAL PRIMARY KEY,
    metric_time TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    dag_run_id VARCHAR(100),
    batch_id VARCHAR(50),
    data_type VARCHAR(50),
    total_records INTEGER,
    valid_records INTEGER,
    invalid_records INTEGER,
    reliability_score FLOAT,
    processing_time_seconds FLOAT,
    source_file VARCHAR(500),
    validation_details JSONB
);

-- Validation: Validation Results
CREATE TABLE IF NOT EXISTS validation_results (
    id SERIAL PRIMARY KEY,
    validation_time TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    batch_id VARCHAR(50),
    data_type VARCHAR(50),
    check_name VARCHAR(100),
    check_passed BOOLEAN,
    check_details JSONB,
    records_checked INTEGER,
    records_failed INTEGER
);

-- Create indexes for common queries
CREATE INDEX IF NOT EXISTS idx_iot_timestamp ON fact_iot_readings(timestamp);
CREATE INDEX IF NOT EXISTS idx_iot_device ON fact_iot_readings(device_id);
CREATE INDEX IF NOT EXISTS idx_orders_created ON fact_orders(created_at);
CREATE INDEX IF NOT EXISTS idx_orders_customer ON fact_orders(customer_id);
CREATE INDEX IF NOT EXISTS idx_metrics_time ON pipeline_metrics(metric_time);
CREATE INDEX IF NOT EXISTS idx_validation_batch ON validation_results(batch_id);
"""


class DatabaseClient:
    """
    Client for PostgreSQL database operations.
    
    Example usage:
        client = DatabaseClient()
        client.initialize_schema()
        client.insert_dataframe(df, 'fact_iot_readings')
        results = client.execute_query("SELECT COUNT(*) FROM fact_iot_readings")
    """
    
    def __init__(
        self,
        connection_string: Optional[str] = None,
        echo: bool = False
    ):
        """
        Initialize database client.
        
        Args:
            connection_string: SQLAlchemy connection string
            echo: If True, log all SQL statements
        """
        self.connection_string = connection_string or db_config.connection_string
        self._engine: Optional[Engine] = None
        self._echo = echo
        logger.info(f"DatabaseClient initialized for {db_config.host}:{db_config.port}/{db_config.database}")
    
    @property
    def engine(self) -> Engine:
        """Get or create SQLAlchemy engine."""
        if self._engine is None:
            self._engine = create_engine(
                self.connection_string,
                echo=self._echo,
                pool_size=5,
                max_overflow=10,
                pool_pre_ping=True
            )
        return self._engine
    
    @contextmanager
    def get_connection(self):
        """Context manager for database connections."""
        conn = self.engine.connect()
        try:
            yield conn
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()
    
    def initialize_schema(self) -> bool:
        """
        Initialize database schema with required tables.
        
        Returns:
            True if successful
        """
        try:
            with self.get_connection() as conn:
                # Split and execute each statement
                statements = [s.strip() for s in CREATE_TABLES_SQL.split(';') if s.strip()]
                for stmt in statements:
                    if stmt and not stmt.startswith('--'):
                        conn.execute(text(stmt))
            logger.info("Database schema initialized successfully")
            return True
        except SQLAlchemyError as e:
            logger.error(f"Failed to initialize schema: {e}")
            return False
    
    def table_exists(self, table_name: str) -> bool:
        """Check if a table exists."""
        inspector = inspect(self.engine)
        return table_name in inspector.get_table_names()
    
    def execute_query(
        self,
        query: str,
        params: Optional[Dict[str, Any]] = None
    ) -> List[Dict]:
        """
        Execute a SQL query and return results.
        
        Args:
            query: SQL query string
            params: Query parameters
            
        Returns:
            List of result dictionaries
        """
        try:
            with self.get_connection() as conn:
                result = conn.execute(text(query), params or {})
                if result.returns_rows:
                    columns = result.keys()
                    return [dict(zip(columns, row)) for row in result.fetchall()]
                return []
        except SQLAlchemyError as e:
            logger.error(f"Query execution failed: {e}")
            raise
    
    def insert_dataframe(
        self,
        df: pd.DataFrame,
        table_name: str,
        if_exists: str = "append",
        chunk_size: int = 1000
    ) -> int:
        """
        Insert a DataFrame into a database table.
        
        Args:
            df: DataFrame to insert
            table_name: Target table name
            if_exists: How to handle existing data ('append', 'replace', 'fail')
            chunk_size: Number of rows per insert batch
            
        Returns:
            Number of rows inserted
        """
        try:
            rows_before = self.get_row_count(table_name) if if_exists == "append" else 0
            
            df.to_sql(
                table_name,
                self.engine,
                if_exists=if_exists,
                index=False,
                chunksize=chunk_size,
                method="multi"
            )
            
            rows_after = self.get_row_count(table_name)
            rows_inserted = rows_after - rows_before if if_exists == "append" else rows_after
            
            logger.info(f"Inserted {rows_inserted} rows into {table_name}")
            return rows_inserted
        except SQLAlchemyError as e:
            logger.error(f"Failed to insert DataFrame: {e}")
            raise
    
    def get_row_count(self, table_name: str) -> int:
        """Get row count for a table."""
        try:
            result = self.execute_query(f"SELECT COUNT(*) as count FROM {table_name}")
            return result[0]["count"] if result else 0
        except SQLAlchemyError:
            return 0
    
    def insert_metric(
        self,
        dag_run_id: str,
        batch_id: str,
        data_type: str,
        total_records: int,
        valid_records: int,
        invalid_records: int,
        processing_time_seconds: float,
        source_file: str,
        validation_details: Optional[Dict] = None
    ) -> bool:
        """
        Insert a pipeline metric record.
        
        Args:
            dag_run_id: Airflow DAG run ID
            batch_id: Batch identifier
            data_type: Type of data ('iot' or 'business')
            total_records: Total records processed
            valid_records: Number of valid records
            invalid_records: Number of invalid records
            processing_time_seconds: Processing duration
            source_file: Source file path
            validation_details: Additional validation info
            
        Returns:
            True if successful
        """
        import json
        
        reliability_score = valid_records / total_records if total_records > 0 else 0.0
        
        query = """
        INSERT INTO pipeline_metrics 
        (dag_run_id, batch_id, data_type, total_records, valid_records, 
         invalid_records, reliability_score, processing_time_seconds, 
         source_file, validation_details)
        VALUES 
        (:dag_run_id, :batch_id, :data_type, :total_records, :valid_records,
         :invalid_records, :reliability_score, :processing_time_seconds,
         :source_file, :validation_details)
        """
        
        try:
            self.execute_query(query, {
                "dag_run_id": dag_run_id,
                "batch_id": batch_id,
                "data_type": data_type,
                "total_records": total_records,
                "valid_records": valid_records,
                "invalid_records": invalid_records,
                "reliability_score": reliability_score,
                "processing_time_seconds": processing_time_seconds,
                "source_file": source_file,
                "validation_details": json.dumps(validation_details) if validation_details else None
            })
            logger.info(f"Inserted metric: reliability={reliability_score:.2%}")
            return True
        except SQLAlchemyError as e:
            logger.error(f"Failed to insert metric: {e}")
            return False
    
    def insert_validation_result(
        self,
        batch_id: str,
        data_type: str,
        check_name: str,
        check_passed: bool,
        records_checked: int,
        records_failed: int,
        check_details: Optional[Dict] = None
    ) -> bool:
        """Insert a validation result record."""
        import json
        
        query = """
        INSERT INTO validation_results
        (batch_id, data_type, check_name, check_passed, check_details,
         records_checked, records_failed)
        VALUES
        (:batch_id, :data_type, :check_name, :check_passed, :check_details,
         :records_checked, :records_failed)
        """
        
        try:
            self.execute_query(query, {
                "batch_id": batch_id,
                "data_type": data_type,
                "check_name": check_name,
                "check_passed": check_passed,
                "check_details": json.dumps(check_details) if check_details else None,
                "records_checked": records_checked,
                "records_failed": records_failed
            })
            return True
        except SQLAlchemyError as e:
            logger.error(f"Failed to insert validation result: {e}")
            return False
    
    def get_reliability_metrics(
        self,
        data_type: Optional[str] = None,
        days: int = 7
    ) -> pd.DataFrame:
        """
        Get reliability metrics for the specified period.
        
        Args:
            data_type: Filter by data type
            days: Number of days to look back
            
        Returns:
            DataFrame with metrics
        """
        query = """
        SELECT 
            DATE_TRUNC('day', metric_time) as date,
            data_type,
            COUNT(*) as batch_count,
            SUM(total_records) as total_records,
            SUM(valid_records) as valid_records,
            SUM(invalid_records) as invalid_records,
            AVG(reliability_score) as avg_reliability,
            MIN(reliability_score) as min_reliability,
            MAX(reliability_score) as max_reliability
        FROM pipeline_metrics
        WHERE metric_time >= CURRENT_TIMESTAMP - INTERVAL ':days days'
        """
        
        if data_type:
            query += " AND data_type = :data_type"
        
        query += " GROUP BY DATE_TRUNC('day', metric_time), data_type ORDER BY date DESC"
        
        params = {"days": days}
        if data_type:
            params["data_type"] = data_type
        
        results = self.execute_query(query, params)
        return pd.DataFrame(results)
    
    def get_overall_reliability(self) -> float:
        """
        Calculate overall reliability score across all data.
        
        Returns:
            Reliability score as float (0.0 to 1.0)
        """
        query = """
        SELECT 
            COALESCE(
                SUM(valid_records)::FLOAT / NULLIF(SUM(total_records), 0),
                0
            ) as overall_reliability
        FROM pipeline_metrics
        """
        
        results = self.execute_query(query)
        return results[0]["overall_reliability"] if results else 0.0
    
    def close(self):
        """Close database connections."""
        if self._engine:
            self._engine.dispose()
            self._engine = None
            logger.info("Database connections closed")


def get_jdbc_properties() -> Dict[str, str]:
    """Get JDBC connection properties for PySpark."""
    return {
        "url": db_config.jdbc_url,
        "user": db_config.user,
        "password": db_config.password,
        "driver": "org.postgresql.Driver"
    }


if __name__ == "__main__":
    # Example usage (won't work without actual database)
    print(f"Connection string: {db_config.connection_string}")
    print(f"JDBC URL: {db_config.jdbc_url}")
    print(f"\nJDBC Properties: {get_jdbc_properties()}")
