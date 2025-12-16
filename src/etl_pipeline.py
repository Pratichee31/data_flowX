"""
Production-Ready ETL Pipeline for Sales Data
Extracts messy data, transforms and validates it, then loads into SQLite database.

Author: DataFlowX Team
Date: December 2025
"""

import logging
import sqlite3
import pandas as pd
import numpy as np
from pathlib import Path
from datetime import datetime
from typing import Tuple, Optional

# Configure enterprise-grade logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler('pipeline.log'),
        logging.StreamHandler()
    ]
)

logger = logging.getLogger(__name__)


class ETLPipeline:
    """
    Complete ETL Pipeline for sales data processing.
    
    Pipeline Stages:
    1. EXTRACT: Read raw CSV data
    2. TRANSFORM: Clean, validate, and enrich data
    3. VALIDATE: Check data quality constraints
    4. LOAD: Write to SQLite database and clean CSV
    """
    
    def __init__(self, input_path: str, output_db: str = 'data/sales_data.db'):
        """
        Initialize ETL pipeline.
        
        Args:
            input_path: Path to raw input CSV file
            output_db: Path to SQLite database file
        """
        self.input_path = input_path
        self.output_db = output_db
        self.raw_data: Optional[pd.DataFrame] = None
        self.clean_data: Optional[pd.DataFrame] = None
        self.stats = {
            'records_input': 0,
            'records_output': 0,
            'duplicates_removed': 0,
            'nulls_fixed': 0,
            'invalid_records': 0
        }
        
        logger.info(f"ETL Pipeline initialized: {input_path} -> {output_db}")
    
    def extract(self) -> pd.DataFrame:
        """
        EXTRACT: Load raw data from CSV file.
        
        Returns:
            Raw DataFrame
            
        Raises:
            FileNotFoundError: If input file doesn't exist
            pd.errors.EmptyDataError: If file is empty
        """
        try:
            logger.info(f"[EXTRACT] Reading data from {self.input_path}")
            
            if not Path(self.input_path).exists():
                raise FileNotFoundError(f"Input file not found: {self.input_path}")
            
            # Read CSV with error handling
            self.raw_data = pd.read_csv(self.input_path)
            
            self.stats['records_input'] = len(self.raw_data)
            logger.info(f"[EXTRACT] Successfully loaded {len(self.raw_data)} records")
            logger.info(f"[EXTRACT] Columns: {', '.join(self.raw_data.columns.tolist())}")
            
            # Log initial data quality issues
            null_count = self.raw_data.isnull().sum().sum()
            if null_count > 0:
                logger.warning(f"[EXTRACT] Detected {null_count} null values in raw data")
            
            return self.raw_data
            
        except FileNotFoundError as e:
            logger.error(f"[EXTRACT] File not found: {str(e)}")
            raise
        except pd.errors.EmptyDataError as e:
            logger.error(f"[EXTRACT] Empty data file: {str(e)}")
            raise
        except Exception as e:
            logger.error(f"[EXTRACT] Unexpected error during extraction: {str(e)}", exc_info=True)
            raise
    
    def transform(self) -> pd.DataFrame:
        """
        TRANSFORM: Clean, validate, and enrich the data.
        
        Transformations applied:
        - Remove duplicate records
        - Handle missing values
        - Fix data types
        - Standardize date formats
        - Remove invalid records
        - Calculate derived columns (Total Revenue)
        
        Returns:
            Cleaned DataFrame
        """
        try:
            logger.info("[TRANSFORM] Starting data transformation")
            
            if self.raw_data is None:
                raise ValueError("No data to transform. Run extract() first.")
            
            df = self.raw_data.copy()
            initial_count = len(df)
            
            # 1. Remove duplicates
            logger.info("[TRANSFORM] Removing duplicate records...")
            duplicates_before = len(df)
            df = df.drop_duplicates(subset=['order_id'], keep='first')
            duplicates_removed = duplicates_before - len(df)
            self.stats['duplicates_removed'] = duplicates_removed
            
            if duplicates_removed > 0:
                logger.warning(f"[TRANSFORM] Removed {duplicates_removed} duplicate records")
            
            # 2. Handle missing values in critical columns
            logger.info("[TRANSFORM] Handling missing values...")
            null_counts_before = df.isnull().sum()
            
            # Fill missing customer names
            if 'customer_name' in df.columns:
                missing_customers = df['customer_name'].isnull().sum()
                if missing_customers > 0:
                    df['customer_name'] = df['customer_name'].fillna('Unknown Customer')
                    logger.warning(f"[TRANSFORM] Filled {missing_customers} missing customer names")
            
            # Fill missing product names
            if 'product_name' in df.columns:
                missing_products = df['product_name'].isnull().sum()
                if missing_products > 0:
                    df['product_name'] = df['product_name'].fillna('Unknown Product')
                    logger.warning(f"[TRANSFORM] Filled {missing_products} missing product names")
            
            # Fill missing regions
            if 'region' in df.columns:
                missing_regions = df['region'].isnull().sum()
                if missing_regions > 0:
                    df['region'] = df['region'].fillna('Unknown')
                    logger.warning(f"[TRANSFORM] Filled {missing_regions} missing regions")
            
            # Fill missing sales reps
            if 'sales_rep' in df.columns:
                missing_reps = df['sales_rep'].isnull().sum()
                if missing_reps > 0:
                    df['sales_rep'] = df['sales_rep'].fillna('Unassigned')
                    logger.warning(f"[TRANSFORM] Filled {missing_reps} missing sales reps")
            
            self.stats['nulls_fixed'] = null_counts_before.sum() - df.isnull().sum().sum()
            
            # 3. Fix data types and handle invalid values
            logger.info("[TRANSFORM] Fixing data types...")
            
            # Convert quantity to numeric, coerce errors to NaN
            if 'quantity' in df.columns:
                df['quantity'] = pd.to_numeric(df['quantity'], errors='coerce')
                invalid_qty = df['quantity'].isnull().sum()
                if invalid_qty > 0:
                    logger.warning(f"[TRANSFORM] Found {invalid_qty} invalid quantity values, setting to 1")
                    df['quantity'] = df['quantity'].fillna(1).astype(int)
            
            # Convert unit_price to numeric
            if 'unit_price' in df.columns:
                df['unit_price'] = pd.to_numeric(df['unit_price'], errors='coerce')
                invalid_price = df['unit_price'].isnull().sum()
                if invalid_price > 0:
                    logger.warning(f"[TRANSFORM] Found {invalid_price} invalid unit prices")
                    df = df.dropna(subset=['unit_price'])  # Drop records with invalid prices
            
            # 4. Remove negative prices
            if 'unit_price' in df.columns:
                negative_prices = (df['unit_price'] < 0).sum()
                if negative_prices > 0:
                    logger.warning(f"[TRANSFORM] Removing {negative_prices} records with negative prices")
                    df = df[df['unit_price'] >= 0]
            
            # 5. Standardize date format
            logger.info("[TRANSFORM] Standardizing date formats...")
            if 'order_date' in df.columns:
                try:
                    # Try parsing multiple date formats
                    df['order_date'] = pd.to_datetime(df['order_date'], errors='coerce')
                    invalid_dates = df['order_date'].isnull().sum()
                    
                    if invalid_dates > 0:
                        logger.warning(f"[TRANSFORM] Found {invalid_dates} invalid dates, removing records")
                        df = df.dropna(subset=['order_date'])
                    
                    # Convert to standard format YYYY-MM-DD
                    df['order_date'] = df['order_date'].dt.strftime('%Y-%m-%d')
                    
                except Exception as e:
                    logger.error(f"[TRANSFORM] Error parsing dates: {str(e)}")
            
            # 6. Calculate derived column: Total Revenue
            logger.info("[TRANSFORM] Calculating Total Revenue...")
            if 'quantity' in df.columns and 'unit_price' in df.columns:
                df['total_revenue'] = df['quantity'] * df['unit_price']
                df['total_revenue'] = df['total_revenue'].round(2)
                logger.info("[TRANSFORM] Added 'total_revenue' column")
            
            # 7. Remove extreme outliers (prices > $10,000)
            if 'unit_price' in df.columns:
                outliers = (df['unit_price'] > 10000).sum()
                if outliers > 0:
                    logger.warning(f"[TRANSFORM] Removing {outliers} outlier records (price > $10,000)")
                    df = df[df['unit_price'] <= 10000]
            
            # Calculate final statistics
            self.stats['invalid_records'] = initial_count - len(df) - duplicates_removed
            self.stats['records_output'] = len(df)
            
            self.clean_data = df
            
            logger.info(f"[TRANSFORM] Transformation complete: {initial_count} -> {len(df)} records")
            logger.info(f"[TRANSFORM] Data quality improved: {self.stats['nulls_fixed']} nulls fixed, "
                       f"{duplicates_removed} duplicates removed")
            
            return self.clean_data
            
        except Exception as e:
            logger.error(f"[TRANSFORM] Transformation failed: {str(e)}", exc_info=True)
            raise
    
    def validate(self) -> bool:
        """
        VALIDATE: Perform data quality checks on cleaned data.
        
        Validation checks:
        - No null values in critical columns
        - All numeric columns are positive
        - No duplicate order IDs
        - Date ranges are reasonable
        
        Returns:
            True if all validations pass, False otherwise
        """
        try:
            logger.info("[VALIDATE] Starting data validation...")
            
            if self.clean_data is None:
                raise ValueError("No data to validate. Run transform() first.")
            
            df = self.clean_data
            validation_passed = True
            
            # Check 1: No nulls in critical columns
            critical_columns = ['order_id', 'order_date', 'quantity', 'unit_price']
            for col in critical_columns:
                if col in df.columns:
                    null_count = df[col].isnull().sum()
                    if null_count > 0:
                        logger.error(f"[VALIDATE] FAILED: {null_count} null values found in {col}")
                        validation_passed = False
                    else:
                        logger.info(f"[VALIDATE] PASSED: No nulls in {col}")
            
            # Check 2: All quantities are positive
            if 'quantity' in df.columns:
                if (df['quantity'] <= 0).any():
                    logger.error("[VALIDATE] FAILED: Found non-positive quantities")
                    validation_passed = False
                else:
                    logger.info("[VALIDATE] PASSED: All quantities are positive")
            
            # Check 3: All prices are positive
            if 'unit_price' in df.columns:
                if (df['unit_price'] <= 0).any():
                    logger.error("[VALIDATE] FAILED: Found non-positive prices")
                    validation_passed = False
                else:
                    logger.info("[VALIDATE] PASSED: All prices are positive")
            
            # Check 4: No duplicate order IDs
            if 'order_id' in df.columns:
                duplicates = df['order_id'].duplicated().sum()
                if duplicates > 0:
                    logger.error(f"[VALIDATE] FAILED: Found {duplicates} duplicate order IDs")
                    validation_passed = False
                else:
                    logger.info("[VALIDATE] PASSED: No duplicate order IDs")
            
            # Check 5: Reasonable date range (within last 5 years)
            if 'order_date' in df.columns:
                try:
                    dates = pd.to_datetime(df['order_date'])
                    min_date = dates.min()
                    max_date = dates.max()
                    
                    if min_date < pd.Timestamp('2020-01-01'):
                        logger.warning(f"[VALIDATE] WARNING: Dates go back to {min_date}")
                    
                    if max_date > pd.Timestamp.now():
                        logger.error("[VALIDATE] FAILED: Future dates detected")
                        validation_passed = False
                    else:
                        logger.info(f"[VALIDATE] PASSED: Date range is reasonable ({min_date} to {max_date})")
                        
                except Exception as e:
                    logger.error(f"[VALIDATE] Error checking dates: {str(e)}")
            
            # Check 6: Data completeness
            completeness = (1 - df.isnull().sum().sum() / (len(df) * len(df.columns))) * 100
            logger.info(f"[VALIDATE] Data completeness: {completeness:.2f}%")
            
            if completeness < 95:
                logger.warning(f"[VALIDATE] WARNING: Data completeness is below 95%")
            
            # Final validation result
            if validation_passed:
                logger.info("[VALIDATE] ✓ All validation checks passed")
            else:
                logger.error("[VALIDATE] ✗ Some validation checks failed")
            
            return validation_passed
            
        except Exception as e:
            logger.error(f"[VALIDATE] Validation error: {str(e)}", exc_info=True)
            return False
    
    def load(self) -> None:
        """
        LOAD: Write cleaned data to SQLite database and CSV file.
        
        Creates:
        - SQLite database with sales_data table
        - Clean CSV file for backup
        """
        try:
            logger.info("[LOAD] Starting data load...")
            
            if self.clean_data is None:
                raise ValueError("No data to load. Run transform() first.")
            
            # Create output directory if it doesn't exist
            db_path = Path(self.output_db)
            db_path.parent.mkdir(parents=True, exist_ok=True)
            
            # 1. Load to SQLite database
            logger.info(f"[LOAD] Writing to SQLite database: {self.output_db}")
            
            try:
                conn = sqlite3.connect(self.output_db)
                
                # Write DataFrame to SQLite
                self.clean_data.to_sql(
                    'sales_data',
                    conn,
                    if_exists='replace',
                    index=False
                )
                
                # Verify the data was written
                cursor = conn.cursor()
                cursor.execute("SELECT COUNT(*) FROM sales_data")
                count = cursor.fetchone()[0]
                
                logger.info(f"[LOAD] Successfully loaded {count} records to database")
                
                # Create index on order_id for better query performance
                cursor.execute("CREATE INDEX IF NOT EXISTS idx_order_id ON sales_data(order_id)")
                logger.info("[LOAD] Created index on order_id")
                
                conn.commit()
                conn.close()
                
            except sqlite3.Error as e:
                logger.error(f"[LOAD] Database error: {str(e)}")
                raise
            
            # 2. Save clean CSV backup
            clean_csv_path = 'data/clean_sales_data.csv'
            logger.info(f"[LOAD] Saving clean CSV backup: {clean_csv_path}")
            
            Path(clean_csv_path).parent.mkdir(parents=True, exist_ok=True)
            self.clean_data.to_csv(clean_csv_path, index=False)
            
            logger.info(f"[LOAD] Successfully saved clean data to {clean_csv_path}")
            logger.info("[LOAD] Load complete")
            
        except Exception as e:
            logger.error(f"[LOAD] Load failed: {str(e)}", exc_info=True)
            raise
    
    def run(self) -> bool:
        """
        Execute the complete ETL pipeline.
        
        Returns:
            True if pipeline succeeded, False otherwise
        """
        pipeline_start = datetime.now()
        
        try:
            logger.info("=" * 80)
            logger.info("ETL PIPELINE EXECUTION STARTED")
            logger.info(f"Timestamp: {pipeline_start.strftime('%Y-%m-%d %H:%M:%S')}")
            logger.info("=" * 80)
            
            # Execute pipeline stages
            self.extract()
            self.transform()
            validation_result = self.validate()
            self.load()
            
            # Calculate execution time
            pipeline_end = datetime.now()
            execution_time = (pipeline_end - pipeline_start).total_seconds()
            
            # Log final summary
            logger.info("=" * 80)
            logger.info("ETL PIPELINE EXECUTION COMPLETED")
            logger.info(f"Execution time: {execution_time:.2f} seconds")
            logger.info("")
            logger.info("PIPELINE STATISTICS:")
            logger.info(f"  - Records Input:       {self.stats['records_input']}")
            logger.info(f"  - Duplicates Removed:  {self.stats['duplicates_removed']}")
            logger.info(f"  - Nulls Fixed:         {self.stats['nulls_fixed']}")
            logger.info(f"  - Invalid Records:     {self.stats['invalid_records']}")
            logger.info(f"  - Records Output:      {self.stats['records_output']}")
            logger.info(f"  - Data Quality Score:  {(self.stats['records_output']/self.stats['records_input']*100):.1f}%")
            logger.info("")
            logger.info(f"Validation Status: {'PASSED ✓' if validation_result else 'FAILED ✗'}")
            logger.info("=" * 80)
            
            return True
            
        except Exception as e:
            logger.critical(f"ETL PIPELINE FAILED: {str(e)}", exc_info=True)
            logger.info("=" * 80)
            return False


def main():
    """Main execution function."""
    try:
        # Initialize and run pipeline
        pipeline = ETLPipeline(
            input_path='data/raw_sales_data.csv',
            output_db='data/sales_data.db'
        )
        
        success = pipeline.run()
        
        if success:
            logger.info("Pipeline completed successfully")
            return 0
        else:
            logger.error("Pipeline completed with errors")
            return 1
            
    except Exception as e:
        logger.critical(f"Fatal error: {str(e)}", exc_info=True)
        return 1


if __name__ == "__main__":
    exit(main())
