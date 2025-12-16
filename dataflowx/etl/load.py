"""
Data Load Module

Handles loading validated data into PostgreSQL data warehouse tables.
"""

import logging
from datetime import datetime
from typing import Dict, List, Optional, Any

import pandas as pd

from dataflowx.config import db_config, s3_config
from dataflowx.io.db_utils import DatabaseClient
from dataflowx.io.s3_utils import S3Client

logger = logging.getLogger(__name__)


class DataLoader:
    """
    Loads validated data into the PostgreSQL data warehouse.
    
    Responsibilities:
    - Load fact tables (fact_iot_readings, fact_orders)
    - Update dimension tables (dim_device, dim_customer)
    - Track load metrics
    - Handle incremental loads
    
    Example usage:
        loader = DataLoader()
        stats = loader.load_iot_data(df, batch_id="abc123")
        loader.load_orders_data(df, batch_id="def456")
    """
    
    def __init__(
        self,
        db_client: Optional[DatabaseClient] = None,
        s3_client: Optional[S3Client] = None
    ):
        """
        Initialize data loader.
        
        Args:
            db_client: Database client instance
            s3_client: S3 client for reading processed data
        """
        self.db_client = db_client or DatabaseClient()
        self.s3_client = s3_client or S3Client()
        
        logger.info("DataLoader initialized")
    
    def load_iot_data(
        self,
        df: pd.DataFrame,
        batch_id: str,
        validate_first: bool = True
    ) -> Dict[str, Any]:
        """
        Load IoT data into fact_iot_readings table.
        
        Args:
            df: DataFrame with IoT readings
            batch_id: Batch identifier for tracking
            validate_first: If True, check data before loading
            
        Returns:
            Load statistics dictionary
        """
        start_time = datetime.utcnow()
        
        # Prepare data for loading
        load_df = df.copy()
        load_df["batch_id"] = batch_id
        load_df["ingestion_time"] = datetime.utcnow()
        
        # Ensure required columns exist
        required_cols = [
            "reading_id", "device_id", "timestamp", "temperature",
            "humidity", "battery_level", "latitude", "longitude",
            "status", "is_valid", "batch_id", "ingestion_time"
        ]
        
        for col in required_cols:
            if col not in load_df.columns:
                load_df[col] = None
        
        # Select and reorder columns
        load_df = load_df[required_cols]
        
        # Validation checks
        if validate_first:
            if len(load_df) == 0:
                logger.warning("Empty DataFrame, nothing to load")
                return {"rows_loaded": 0, "status": "empty"}
            
            null_ids = load_df["reading_id"].isna().sum()
            if null_ids > 0:
                logger.warning(f"{null_ids} records have null reading_id")
        
        # Load data
        try:
            rows_loaded = self.db_client.insert_dataframe(
                load_df, 
                "fact_iot_readings",
                if_exists="append"
            )
            
            load_time = (datetime.utcnow() - start_time).total_seconds()
            
            stats = {
                "table": "fact_iot_readings",
                "batch_id": batch_id,
                "rows_loaded": rows_loaded,
                "valid_rows": int(load_df["is_valid"].sum()),
                "invalid_rows": int((~load_df["is_valid"]).sum()),
                "load_time_seconds": load_time,
                "status": "success"
            }
            
            logger.info(
                f"Loaded {rows_loaded} IoT records "
                f"(batch: {batch_id}, time: {load_time:.2f}s)"
            )
            
            return stats
            
        except Exception as e:
            logger.error(f"Failed to load IoT data: {e}")
            return {
                "batch_id": batch_id,
                "rows_loaded": 0,
                "status": "failed",
                "error": str(e)
            }
    
    def load_orders_data(
        self,
        df: pd.DataFrame,
        batch_id: str,
        validate_first: bool = True
    ) -> Dict[str, Any]:
        """
        Load order data into fact_orders table.
        
        Args:
            df: DataFrame with orders
            batch_id: Batch identifier
            validate_first: If True, check data before loading
            
        Returns:
            Load statistics dictionary
        """
        start_time = datetime.utcnow()
        
        # Prepare data
        load_df = df.copy()
        load_df["batch_id"] = batch_id
        load_df["ingestion_time"] = datetime.utcnow()
        
        required_cols = [
            "order_id", "customer_id", "device_id", "order_amount",
            "currency", "created_at", "updated_at", "status",
            "payment_method", "shipping_country", "items_count",
            "discount_applied", "is_valid", "batch_id", "ingestion_time"
        ]
        
        for col in required_cols:
            if col not in load_df.columns:
                load_df[col] = None
        
        load_df = load_df[required_cols]
        
        # Load data
        try:
            rows_loaded = self.db_client.insert_dataframe(
                load_df,
                "fact_orders",
                if_exists="append"
            )
            
            load_time = (datetime.utcnow() - start_time).total_seconds()
            
            stats = {
                "table": "fact_orders",
                "batch_id": batch_id,
                "rows_loaded": rows_loaded,
                "valid_rows": int(load_df["is_valid"].sum()) if "is_valid" in load_df else rows_loaded,
                "invalid_rows": int((~load_df["is_valid"]).sum()) if "is_valid" in load_df else 0,
                "load_time_seconds": load_time,
                "status": "success"
            }
            
            logger.info(
                f"Loaded {rows_loaded} order records "
                f"(batch: {batch_id}, time: {load_time:.2f}s)"
            )
            
            return stats
            
        except Exception as e:
            logger.error(f"Failed to load orders data: {e}")
            return {
                "batch_id": batch_id,
                "rows_loaded": 0,
                "status": "failed",
                "error": str(e)
            }
    
    def update_device_dimension(
        self,
        df: pd.DataFrame
    ) -> int:
        """
        Update dim_device table with new devices.
        
        Args:
            df: DataFrame with device information
            
        Returns:
            Number of devices upserted
        """
        if "device_id" not in df.columns:
            logger.warning("No device_id column in DataFrame")
            return 0
        
        # Extract unique devices
        device_cols = ["device_id"]
        optional_cols = ["device_type", "base_latitude", "base_longitude"]
        
        for col in optional_cols:
            if col in df.columns:
                device_cols.append(col)
        
        devices_df = df[device_cols].drop_duplicates(subset=["device_id"])
        devices_df["created_at"] = datetime.utcnow()
        devices_df["updated_at"] = datetime.utcnow()
        
        # Simple append (in production, would use upsert)
        try:
            rows = self.db_client.insert_dataframe(
                devices_df,
                "dim_device",
                if_exists="append"
            )
            logger.info(f"Updated {rows} devices in dim_device")
            return rows
        except Exception as e:
            logger.error(f"Failed to update device dimension: {e}")
            return 0
    
    def update_customer_dimension(
        self,
        df: pd.DataFrame
    ) -> int:
        """
        Update dim_customer table.
        
        Args:
            df: DataFrame with customer information
            
        Returns:
            Number of customers upserted
        """
        if "customer_id" not in df.columns:
            logger.warning("No customer_id column in DataFrame")
            return 0
        
        customer_cols = ["customer_id"]
        optional_cols = ["email", "country", "segment", "lifetime_value", "created_at"]
        
        for col in optional_cols:
            if col in df.columns:
                customer_cols.append(col)
        
        customers_df = df[customer_cols].drop_duplicates(subset=["customer_id"])
        customers_df["updated_at"] = datetime.utcnow()
        
        try:
            rows = self.db_client.insert_dataframe(
                customers_df,
                "dim_customer",
                if_exists="append"
            )
            logger.info(f"Updated {rows} customers in dim_customer")
            return rows
        except Exception as e:
            logger.error(f"Failed to update customer dimension: {e}")
            return 0
    
    def load_from_s3(
        self,
        s3_key: str,
        data_type: str,
        batch_id: Optional[str] = None
    ) -> Dict[str, Any]:
        """
        Load data directly from S3 into the warehouse.
        
        Args:
            s3_key: S3 object key
            data_type: Type of data ('iot' or 'business')
            batch_id: Optional batch ID (extracted from key if not provided)
            
        Returns:
            Load statistics
        """
        # Extract batch_id from filename if not provided
        if batch_id is None:
            from pathlib import Path
            filename = Path(s3_key).stem
            batch_id = filename.replace("batch_", "") if filename.startswith("batch_") else filename
        
        # Download data
        df = self.s3_client.download_dataframe(s3_key)
        if df is None:
            return {
                "s3_key": s3_key,
                "status": "failed",
                "error": "Failed to download from S3"
            }
        
        # Load based on data type
        if data_type == "iot":
            return self.load_iot_data(df, batch_id)
        elif data_type == "business":
            return self.load_orders_data(df, batch_id)
        else:
            return {
                "status": "failed",
                "error": f"Unknown data type: {data_type}"
            }
    
    def get_load_summary(
        self,
        batch_id: Optional[str] = None
    ) -> pd.DataFrame:
        """
        Get summary of loaded data.
        
        Args:
            batch_id: Optional filter by batch
            
        Returns:
            DataFrame with load summary
        """
        query = """
        SELECT 
            'iot' as data_type,
            COUNT(*) as total_records,
            SUM(CASE WHEN is_valid THEN 1 ELSE 0 END) as valid_records,
            COUNT(DISTINCT batch_id) as batches,
            MIN(ingestion_time) as first_load,
            MAX(ingestion_time) as last_load
        FROM fact_iot_readings
        """
        
        if batch_id:
            query += f" WHERE batch_id = '{batch_id}'"
        
        query += """
        UNION ALL
        SELECT 
            'business' as data_type,
            COUNT(*) as total_records,
            SUM(CASE WHEN is_valid THEN 1 ELSE 0 END) as valid_records,
            COUNT(DISTINCT batch_id) as batches,
            MIN(ingestion_time) as first_load,
            MAX(ingestion_time) as last_load
        FROM fact_orders
        """
        
        if batch_id:
            query += f" WHERE batch_id = '{batch_id}'"
        
        results = self.db_client.execute_query(query)
        return pd.DataFrame(results)


if __name__ == "__main__":
    # Example usage
    print("DataLoader module loaded")
    print(f"Database: {db_config.host}:{db_config.port}/{db_config.database}")
