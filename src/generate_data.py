"""
Mock Data Generator for ETL Pipeline
Generates intentionally messy sales data to simulate real-world data quality issues.

Author: DataFlowX Team
Date: December 2025
"""

import logging
import random
import pandas as pd
from faker import Faker
from datetime import datetime, timedelta
from pathlib import Path

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler('pipeline.log'),
        logging.StreamHandler()
    ]
)

logger = logging.getLogger(__name__)


class SalesDataGenerator:
    """
    Generates mock sales data with intentional data quality issues.
    
    Simulates common data problems found in real-world scenarios:
    - Missing values (nulls)
    - Duplicate records
    - Invalid data types
    - Inconsistent formatting
    - Outliers and anomalies
    """
    
    def __init__(self, num_records: int = 1000, error_rate: float = 0.15):
        """
        Initialize the data generator.
        
        Args:
            num_records: Number of records to generate
            error_rate: Percentage of records that will contain errors (0.0 to 1.0)
        """
        self.num_records = num_records
        self.error_rate = error_rate
        self.fake = Faker()
        Faker.seed(42)  # For reproducibility
        random.seed(42)
        
        logger.info(f"Initialized SalesDataGenerator with {num_records} records and {error_rate*100}% error rate")
    
    def _generate_clean_record(self, record_id: int) -> dict:
        """Generate a single clean sales record."""
        order_date = self.fake.date_between(start_date='-2y', end_date='today')
        
        return {
            'order_id': f'ORD-{record_id:06d}',
            'order_date': order_date.strftime('%Y-%m-%d'),
            'customer_id': f'CUST-{random.randint(1000, 9999)}',
            'customer_name': self.fake.name(),
            'product_id': f'PROD-{random.randint(100, 999)}',
            'product_name': random.choice([
                'Laptop', 'Desktop', 'Monitor', 'Keyboard', 'Mouse',
                'Headphones', 'Webcam', 'Printer', 'Router', 'Cable'
            ]),
            'quantity': random.randint(1, 10),
            'unit_price': round(random.uniform(10.0, 2000.0), 2),
            'region': random.choice(['North', 'South', 'East', 'West', 'Central']),
            'sales_rep': self.fake.name(),
            'status': random.choice(['Completed', 'Pending', 'Shipped', 'Cancelled'])
        }
    
    def _inject_errors(self, record: dict) -> dict:
        """Inject random errors into a clean record."""
        if random.random() > self.error_rate:
            return record  # No errors for this record
        
        error_types = []
        
        # Random null values
        if random.random() < 0.3:
            null_field = random.choice(['customer_name', 'product_name', 'sales_rep', 'region'])
            record[null_field] = None
            error_types.append('null_value')
        
        # Invalid data types (strings in numeric fields)
        if random.random() < 0.2:
            record['quantity'] = 'N/A'
            error_types.append('invalid_type')
        
        # Negative values
        if random.random() < 0.15:
            record['unit_price'] = -abs(record['unit_price'])
            error_types.append('negative_value')
        
        # Invalid date formats
        if random.random() < 0.2:
            record['order_date'] = self.fake.date_between(start_date='-2y', end_date='today').strftime('%m/%d/%Y')
            error_types.append('wrong_date_format')
        
        # Extreme outliers
        if random.random() < 0.1:
            record['unit_price'] = round(random.uniform(50000.0, 100000.0), 2)
            error_types.append('outlier')
        
        if error_types:
            logger.debug(f"Injected errors in record {record.get('order_id', 'unknown')}: {', '.join(error_types)}")
        
        return record
    
    def generate_data(self, output_path: str = 'data/raw_sales_data.csv') -> pd.DataFrame:
        """
        Generate the complete dataset with intentional errors.
        
        Args:
            output_path: Path where the CSV file will be saved
            
        Returns:
            Generated DataFrame
        """
        try:
            logger.info(f"Starting data generation: {self.num_records} records")
            
            # Generate clean records
            records = []
            for i in range(1, self.num_records + 1):
                record = self._generate_clean_record(i)
                record = self._inject_errors(record)
                records.append(record)
            
            # Create DataFrame
            df = pd.DataFrame(records)
            
            # Inject duplicate records (5% duplicates)
            num_duplicates = int(self.num_records * 0.05)
            duplicate_indices = random.sample(range(len(df)), num_duplicates)
            duplicates = df.iloc[duplicate_indices].copy()
            df = pd.concat([df, duplicates], ignore_index=True)
            
            logger.warning(f"Injected {num_duplicates} duplicate records")
            
            # Shuffle the dataset
            df = df.sample(frac=1, random_state=42).reset_index(drop=True)
            
            # Create output directory if it doesn't exist
            output_file = Path(output_path)
            output_file.parent.mkdir(parents=True, exist_ok=True)
            
            # Save to CSV
            df.to_csv(output_path, index=False)
            logger.info(f"Successfully generated {len(df)} records and saved to {output_path}")
            
            # Log data quality summary
            null_count = df.isnull().sum().sum()
            logger.warning(f"Data quality report: {null_count} null values detected across all columns")
            
            return df
            
        except Exception as e:
            logger.error(f"Failed to generate data: {str(e)}", exc_info=True)
            raise


def main():
    """Main execution function."""
    try:
        logger.info("=" * 80)
        logger.info("MOCK DATA GENERATION STARTED")
        logger.info("=" * 80)
        
        # Initialize generator
        generator = SalesDataGenerator(num_records=1000, error_rate=0.15)
        
        # Generate data
        df = generator.generate_data('data/raw_sales_data.csv')
        
        # Summary statistics
        logger.info("=" * 80)
        logger.info("GENERATION SUMMARY")
        logger.info(f"Total records generated: {len(df)}")
        logger.info(f"Columns: {', '.join(df.columns.tolist())}")
        logger.info(f"Null values per column:")
        for col, count in df.isnull().sum().items():
            if count > 0:
                logger.warning(f"  - {col}: {count} nulls ({count/len(df)*100:.1f}%)")
        logger.info("=" * 80)
        
        logger.info("Mock data generation completed successfully")
        
    except Exception as e:
        logger.critical(f"Data generation failed with error: {str(e)}", exc_info=True)
        raise


if __name__ == "__main__":
    main()
