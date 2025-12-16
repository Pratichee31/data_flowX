"""
PySpark Transform Module

Performs data transformations using PySpark for scalable processing.
Includes data cleaning, schema standardization, and analytics preparation.
"""

import logging
from datetime import datetime
from typing import Dict, List, Optional, Tuple, Any

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, FloatType, 
    IntegerType, TimestampType, BooleanType
)

from dataflowx.config import spark_config, validation_config, db_config

logger = logging.getLogger(__name__)


# Schema definitions for data types
IOT_SCHEMA = StructType([
    StructField("device_id", StringType(), False),
    StructField("timestamp", StringType(), False),
    StructField("temperature", FloatType(), True),
    StructField("humidity", FloatType(), True),
    StructField("battery_level", FloatType(), True),
    StructField("latitude", FloatType(), True),
    StructField("longitude", FloatType(), True),
    StructField("status", StringType(), True),
    StructField("reading_id", StringType(), False),
])

BUSINESS_SCHEMA = StructType([
    StructField("order_id", StringType(), False),
    StructField("customer_id", StringType(), False),
    StructField("device_id", StringType(), True),
    StructField("order_amount", FloatType(), True),
    StructField("currency", StringType(), True),
    StructField("created_at", StringType(), False),
    StructField("updated_at", StringType(), True),
    StructField("status", StringType(), True),
    StructField("payment_method", StringType(), True),
    StructField("shipping_country", StringType(), True),
    StructField("items_count", IntegerType(), True),
    StructField("discount_applied", FloatType(), True),
])


class SparkTransformer:
    """
    PySpark-based data transformer for ETL operations.
    
    Responsibilities:
    - Clean and standardize data schemas
    - Handle missing values and invalid ranges
    - Join IoT and business data
    - Partition output for efficient storage
    
    Example usage:
        transformer = SparkTransformer()
        cleaned_df = transformer.clean_iot_data(raw_df)
        joined_df = transformer.join_iot_business(iot_df, business_df)
        transformer.stop()
    """
    
    def __init__(
        self,
        app_name: Optional[str] = None,
        master: Optional[str] = None,
        config: Optional[Dict[str, str]] = None
    ):
        """
        Initialize Spark transformer.
        
        Args:
            app_name: Spark application name
            master: Spark master URL
            config: Additional Spark configuration
        """
        self.app_name = app_name or spark_config.app_name
        self.master = master or spark_config.master
        self._spark: Optional[SparkSession] = None
        self._custom_config = config or {}
        
        logger.info(f"SparkTransformer initialized: {self.app_name}")
    
    @property
    def spark(self) -> SparkSession:
        """Get or create Spark session."""
        if self._spark is None:
            builder = (
                SparkSession.builder
                .appName(self.app_name)
                .master(self.master)
                .config("spark.sql.session.timeZone", "UTC")
                .config("spark.sql.adaptive.enabled", "true")
                .config("spark.executor.memory", spark_config.executor_memory)
                .config("spark.driver.memory", spark_config.driver_memory)
            )
            
            # Add JDBC driver for PostgreSQL
            builder = builder.config(
                "spark.jars.packages",
                "org.postgresql:postgresql:42.6.0"
            )
            
            # Add custom config
            for key, value in self._custom_config.items():
                builder = builder.config(key, value)
            
            self._spark = builder.getOrCreate()
            logger.info(f"Created Spark session: {self._spark.version}")
        
        return self._spark
    
    def stop(self):
        """Stop Spark session."""
        if self._spark is not None:
            self._spark.stop()
            self._spark = None
            logger.info("Spark session stopped")
    
    def read_parquet(self, path: str) -> DataFrame:
        """Read Parquet file(s) from path."""
        return self.spark.read.parquet(path)
    
    def read_csv(self, path: str, header: bool = True) -> DataFrame:
        """Read CSV file(s) from path."""
        return self.spark.read.option("header", header).csv(path)
    
    def read_json(self, path: str) -> DataFrame:
        """Read JSON file(s) from path."""
        return self.spark.read.json(path)
    
    def clean_iot_data(
        self,
        df: DataFrame,
        drop_invalid: bool = False
    ) -> Tuple[DataFrame, Dict[str, int]]:
        """
        Clean and validate IoT data.
        
        Operations:
        - Convert timestamp strings to proper timestamps
        - Clamp values to valid ranges
        - Mark invalid records
        - Handle missing values
        
        Args:
            df: Raw IoT DataFrame
            drop_invalid: If True, drop invalid records instead of marking them
            
        Returns:
            Tuple of (cleaned DataFrame, statistics dict)
        """
        total_count = df.count()
        
        # Convert timestamp
        cleaned = df.withColumn(
            "timestamp",
            F.to_timestamp(F.col("timestamp"))
        )
        
        # Add validation flags
        cleaned = cleaned.withColumn(
            "is_valid_temp",
            F.when(
                (F.col("temperature").isNull()) |
                (F.col("temperature") < validation_config.temp_min) |
                (F.col("temperature") > validation_config.temp_max),
                False
            ).otherwise(True)
        )
        
        cleaned = cleaned.withColumn(
            "is_valid_humidity",
            F.when(
                (F.col("humidity").isNull()) |
                (F.col("humidity") < validation_config.humidity_min) |
                (F.col("humidity") > validation_config.humidity_max),
                False
            ).otherwise(True)
        )
        
        cleaned = cleaned.withColumn(
            "is_valid_battery",
            F.when(
                (F.col("battery_level").isNull()) |
                (F.col("battery_level") < validation_config.battery_min) |
                (F.col("battery_level") > validation_config.battery_max),
                False
            ).otherwise(True)
        )
        
        # Overall validity flag
        cleaned = cleaned.withColumn(
            "is_valid",
            F.col("is_valid_temp") & F.col("is_valid_humidity") & F.col("is_valid_battery")
        )
        
        # Clamp temperature to valid range (for valid records)
        cleaned = cleaned.withColumn(
            "temperature_cleaned",
            F.when(
                F.col("is_valid_temp"),
                F.col("temperature")
            ).otherwise(
                F.when(
                    F.col("temperature") < validation_config.temp_min,
                    F.lit(validation_config.temp_min)
                ).when(
                    F.col("temperature") > validation_config.temp_max,
                    F.lit(validation_config.temp_max)
                ).otherwise(F.lit(None))
            )
        )
        
        # Clamp humidity
        cleaned = cleaned.withColumn(
            "humidity_cleaned",
            F.when(
                F.col("is_valid_humidity"),
                F.col("humidity")
            ).otherwise(
                F.when(
                    F.col("humidity") < validation_config.humidity_min,
                    F.lit(validation_config.humidity_min)
                ).when(
                    F.col("humidity") > validation_config.humidity_max,
                    F.lit(validation_config.humidity_max)
                ).otherwise(F.lit(None))
            )
        )
        
        # Add processing metadata
        cleaned = cleaned.withColumn(
            "processed_at",
            F.current_timestamp()
        )
        
        # Calculate statistics
        valid_count = cleaned.filter(F.col("is_valid")).count()
        invalid_count = total_count - valid_count
        
        stats = {
            "total_records": total_count,
            "valid_records": valid_count,
            "invalid_records": invalid_count,
            "invalid_temp_count": cleaned.filter(~F.col("is_valid_temp")).count(),
            "invalid_humidity_count": cleaned.filter(~F.col("is_valid_humidity")).count(),
            "invalid_battery_count": cleaned.filter(~F.col("is_valid_battery")).count(),
            "reliability_score": valid_count / total_count if total_count > 0 else 0.0
        }
        
        if drop_invalid:
            cleaned = cleaned.filter(F.col("is_valid"))
        
        # Drop intermediate columns, keep cleaned values
        final_columns = [
            "device_id", "timestamp", 
            F.col("temperature_cleaned").alias("temperature"),
            F.col("humidity_cleaned").alias("humidity"),
            "battery_level", "latitude", "longitude", 
            "status", "reading_id", "is_valid", "processed_at"
        ]
        
        logger.info(
            f"Cleaned IoT data: {valid_count}/{total_count} valid "
            f"(reliability: {stats['reliability_score']:.2%})"
        )
        
        return cleaned.select(*final_columns), stats
    
    def clean_business_data(
        self,
        df: DataFrame,
        drop_invalid: bool = False
    ) -> Tuple[DataFrame, Dict[str, int]]:
        """
        Clean and validate business/order data.
        
        Args:
            df: Raw business DataFrame
            drop_invalid: If True, drop invalid records
            
        Returns:
            Tuple of (cleaned DataFrame, statistics dict)
        """
        total_count = df.count()
        
        # Convert timestamps
        cleaned = df.withColumn(
            "created_at",
            F.to_timestamp(F.col("created_at"))
        ).withColumn(
            "updated_at",
            F.to_timestamp(F.col("updated_at"))
        )
        
        # Validation flags
        cleaned = cleaned.withColumn(
            "is_valid_amount",
            F.when(
                (F.col("order_amount").isNull()) |
                (F.col("order_amount") <= 0) |
                (F.col("order_amount") > validation_config.order_amount_max),
                False
            ).otherwise(True)
        )
        
        cleaned = cleaned.withColumn(
            "is_valid_items",
            F.when(
                (F.col("items_count").isNull()) | (F.col("items_count") <= 0),
                False
            ).otherwise(True)
        )
        
        cleaned = cleaned.withColumn(
            "is_valid_currency",
            F.col("currency").isin(
                ["USD", "CAD", "GBP", "EUR", "AUD", "JPY", "BRL", "INR", "MXN"]
            )
        )
        
        # Future date check
        cleaned = cleaned.withColumn(
            "is_valid_date",
            F.col("created_at") <= F.current_timestamp()
        )
        
        # Overall validity
        cleaned = cleaned.withColumn(
            "is_valid",
            F.col("is_valid_amount") & F.col("is_valid_items") & 
            F.col("is_valid_currency") & F.col("is_valid_date")
        )
        
        # Add processing metadata
        cleaned = cleaned.withColumn(
            "processed_at",
            F.current_timestamp()
        )
        
        # Statistics
        valid_count = cleaned.filter(F.col("is_valid")).count()
        invalid_count = total_count - valid_count
        
        stats = {
            "total_records": total_count,
            "valid_records": valid_count,
            "invalid_records": invalid_count,
            "invalid_amount_count": cleaned.filter(~F.col("is_valid_amount")).count(),
            "invalid_items_count": cleaned.filter(~F.col("is_valid_items")).count(),
            "invalid_currency_count": cleaned.filter(~F.col("is_valid_currency")).count(),
            "invalid_date_count": cleaned.filter(~F.col("is_valid_date")).count(),
            "reliability_score": valid_count / total_count if total_count > 0 else 0.0
        }
        
        if drop_invalid:
            cleaned = cleaned.filter(F.col("is_valid"))
        
        # Select final columns
        final_columns = [
            "order_id", "customer_id", "device_id", "order_amount",
            "currency", "created_at", "updated_at", "status",
            "payment_method", "shipping_country", "items_count",
            "discount_applied", "is_valid", "processed_at"
        ]
        
        logger.info(
            f"Cleaned business data: {valid_count}/{total_count} valid "
            f"(reliability: {stats['reliability_score']:.2%})"
        )
        
        return cleaned.select(*final_columns), stats
    
    def join_iot_business(
        self,
        iot_df: DataFrame,
        business_df: DataFrame
    ) -> DataFrame:
        """
        Join IoT and business data on device_id for analytics.
        
        This creates a denormalized view linking orders to device readings.
        
        Args:
            iot_df: Cleaned IoT DataFrame
            business_df: Cleaned business DataFrame
            
        Returns:
            Joined DataFrame
        """
        # Get the latest reading per device for joining
        window_spec = (
            F.window("timestamp", "1 hour")
        )
        
        # Aggregate IoT data by device and hour
        iot_agg = iot_df.groupBy(
            "device_id",
            F.date_trunc("hour", "timestamp").alias("hour")
        ).agg(
            F.avg("temperature").alias("avg_temperature"),
            F.avg("humidity").alias("avg_humidity"),
            F.avg("battery_level").alias("avg_battery"),
            F.count("*").alias("reading_count")
        )
        
        # Join business data with IoT aggregates
        # Orders are joined on device_id and created_at hour
        business_with_hour = business_df.withColumn(
            "hour",
            F.date_trunc("hour", "created_at")
        )
        
        joined = business_with_hour.join(
            iot_agg,
            ["device_id", "hour"],
            "left"
        )
        
        logger.info(f"Joined {joined.count()} records from IoT and business data")
        
        return joined
    
    def add_partitions(
        self,
        df: DataFrame,
        timestamp_col: str = "timestamp"
    ) -> DataFrame:
        """
        Add partition columns for efficient storage.
        
        Args:
            df: Input DataFrame
            timestamp_col: Column to use for partitioning
            
        Returns:
            DataFrame with partition columns
        """
        return (
            df
            .withColumn("year", F.year(timestamp_col))
            .withColumn("month", F.month(timestamp_col))
            .withColumn("day", F.dayofmonth(timestamp_col))
            .withColumn("hour", F.hour(timestamp_col))
        )
    
    def write_parquet(
        self,
        df: DataFrame,
        path: str,
        mode: str = "overwrite",
        partition_by: Optional[List[str]] = None
    ):
        """
        Write DataFrame to Parquet.
        
        Args:
            df: DataFrame to write
            path: Output path
            mode: Write mode ('overwrite', 'append')
            partition_by: Columns to partition by
        """
        writer = df.write.mode(mode)
        
        if partition_by:
            writer = writer.partitionBy(*partition_by)
        
        writer.parquet(path)
        logger.info(f"Wrote DataFrame to {path}")
    
    def write_to_postgres(
        self,
        df: DataFrame,
        table_name: str,
        mode: str = "append"
    ):
        """
        Write DataFrame to PostgreSQL.
        
        Args:
            df: DataFrame to write
            table_name: Target table name
            mode: Write mode
        """
        (
            df.write
            .format("jdbc")
            .option("url", db_config.jdbc_url)
            .option("dbtable", table_name)
            .option("user", db_config.user)
            .option("password", db_config.password)
            .option("driver", "org.postgresql.Driver")
            .mode(mode)
            .save()
        )
        logger.info(f"Wrote DataFrame to PostgreSQL table: {table_name}")
    
    def calculate_aggregates(
        self,
        df: DataFrame,
        group_by_cols: List[str],
        agg_cols: Dict[str, List[str]]
    ) -> DataFrame:
        """
        Calculate aggregate metrics.
        
        Args:
            df: Input DataFrame
            group_by_cols: Columns to group by
            agg_cols: Dict mapping column names to aggregation functions
            
        Returns:
            Aggregated DataFrame
            
        Example:
            aggs = {"temperature": ["avg", "min", "max"], "humidity": ["avg"]}
            result = transformer.calculate_aggregates(df, ["device_id"], aggs)
        """
        agg_exprs = []
        for col, funcs in agg_cols.items():
            for func in funcs:
                if func == "avg":
                    agg_exprs.append(F.avg(col).alias(f"avg_{col}"))
                elif func == "min":
                    agg_exprs.append(F.min(col).alias(f"min_{col}"))
                elif func == "max":
                    agg_exprs.append(F.max(col).alias(f"max_{col}"))
                elif func == "sum":
                    agg_exprs.append(F.sum(col).alias(f"sum_{col}"))
                elif func == "count":
                    agg_exprs.append(F.count(col).alias(f"count_{col}"))
                elif func == "stddev":
                    agg_exprs.append(F.stddev(col).alias(f"stddev_{col}"))
        
        return df.groupBy(*group_by_cols).agg(*agg_exprs)


def create_spark_session(
    app_name: str = "DataFlowX",
    master: str = "local[*]"
) -> SparkSession:
    """
    Create a standalone Spark session.
    
    Args:
        app_name: Application name
        master: Spark master URL
        
    Returns:
        SparkSession instance
    """
    return (
        SparkSession.builder
        .appName(app_name)
        .master(master)
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )


if __name__ == "__main__":
    # Example usage
    print("SparkTransformer module loaded")
    print(f"Default app name: {spark_config.app_name}")
    print(f"Default master: {spark_config.master}")
