"""
Simple ETL DAG - Student-Friendly Version

A beginner-friendly data pipeline that:
1. Generates sample IoT sensor data
2. Validates the data (checks for errors)
3. Saves clean data to PostgreSQL

This is a learning project - each step is simple and well-commented!
"""

from datetime import datetime, timedelta
import logging
import pandas as pd

from airflow import DAG
from airflow.operators.python import PythonOperator

# Set up logging so we can see what's happening
logger = logging.getLogger(__name__)


# =============================================================================
# Step 1: Generate Sample Data
# =============================================================================

def generate_sample_data(**context):
    """
    Creates fake IoT sensor data for testing.
    
    In a real project, this would read from actual sensors or APIs.
    For learning, we generate random but realistic data.
    """
    import random
    from datetime import datetime
    
    logger.info("📊 Generating sample sensor data...")
    
    # Create 100 fake sensor readings
    data = []
    for i in range(100):
        reading = {
            'sensor_id': f'SENSOR-{i:03d}',
            'temperature': round(random.uniform(15.0, 35.0), 1),  # Normal temp range
            'humidity': round(random.uniform(30.0, 70.0), 1),     # Normal humidity
            'timestamp': datetime.now().isoformat(),
        }
        data.append(reading)
    
    # Sometimes add bad data to test validation (5% of the time)
    if random.random() < 0.05:
        data[0]['temperature'] = 150.0  # Invalid - too hot!
        logger.warning("⚠️  Added some bad data to test validation")
    
    # Save to a temporary file (in real project, would upload to S3)
    df = pd.DataFrame(data)
    df.to_csv('/tmp/sensor_data.csv', index=False)
    
    logger.info(f"✅ Generated {len(data)} sensor readings")
    return len(data)


# =============================================================================
# Step 2: Validate Data
# =============================================================================

def validate_data(**context):
    """
    Checks if the data looks good before saving to database.
    
    Validation checks:
    - Are there any missing values?
    - Is temperature in a realistic range?
    - Is humidity between 0-100%?
    """
    logger.info("🔍 Validating data...")
    
    # Read the data we generated
    df = pd.read_csv('/tmp/sensor_data.csv')
    
    total_records = len(df)
    valid_records = 0
    errors = []
    
    # Check each row
    for idx, row in df.iterrows():
        is_valid = True
        
        # Check 1: Missing values?
        if pd.isna(row['temperature']) or pd.isna(row['humidity']):
            errors.append(f"Row {idx}: Missing values")
            is_valid = False
        
        # Check 2: Temperature in valid range? (-40°C to 85°C for sensors)
        if row['temperature'] < -40 or row['temperature'] > 85:
            errors.append(f"Row {idx}: Invalid temperature {row['temperature']}")
            is_valid = False
        
        # Check 3: Humidity between 0-100%?
        if row['humidity'] < 0 or row['humidity'] > 100:
            errors.append(f"Row {idx}: Invalid humidity {row['humidity']}")
            is_valid = False
        
        if is_valid:
            valid_records += 1
    
    # Calculate data quality score
    quality_score = (valid_records / total_records) * 100
    
    logger.info(f"📈 Data Quality: {quality_score:.1f}% ({valid_records}/{total_records} valid)")
    
    if errors:
        logger.warning(f"⚠️  Found {len(errors)} errors:")
        for error in errors[:5]:  # Show first 5 errors
            logger.warning(f"   {error}")
    
    # Save only valid data
    df['is_valid'] = df.apply(
        lambda row: (
            not pd.isna(row['temperature']) and
            not pd.isna(row['humidity']) and
            -40 <= row['temperature'] <= 85 and
            0 <= row['humidity'] <= 100
        ),
        axis=1
    )
    
    df.to_csv('/tmp/validated_data.csv', index=False)
    
    return {
        'total': total_records,
        'valid': valid_records,
        'quality_score': quality_score
    }


# =============================================================================
# Step 3: Save to Database
# =============================================================================

def save_to_database(**context):
    """
    Saves the validated data to PostgreSQL database.
    
    In interviews, you can explain this is where clean data
    goes into the data warehouse for analytics.
    """
    import psycopg2
    from psycopg2 import sql
    
    logger.info("💾 Saving data to database...")
    
    # Read validated data
    df = pd.read_csv('/tmp/validated_data.csv')
    
    # Only save valid records
    valid_data = df[df['is_valid'] == True].copy()
    
    try:
        # Connect to PostgreSQL
        # (credentials are in docker-compose.yml)
        conn = psycopg2.connect(
            host='postgres',
            database='dataflowx',
            user='dataflowx',
            password='dataflowx123'
        )
        cur = conn.cursor()
        
        # Create table if it doesn't exist
        create_table = """
        CREATE TABLE IF NOT EXISTS sensor_readings (
            sensor_id VARCHAR(50),
            temperature FLOAT,
            humidity FLOAT,
            timestamp TIMESTAMP,
            loaded_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
        """
        cur.execute(create_table)
        
        # Insert data
        for _, row in valid_data.iterrows():
            insert_query = """
            INSERT INTO sensor_readings (sensor_id, temperature, humidity, timestamp)
            VALUES (%s, %s, %s, %s)
            """
            cur.execute(insert_query, (
                row['sensor_id'],
                row['temperature'],
                row['humidity'],
                row['timestamp']
            ))
        
        conn.commit()
        cur.close()
        conn.close()
        
        logger.info(f"✅ Saved {len(valid_data)} records to database!")
        
        return len(valid_data)
        
    except Exception as e:
        logger.error(f"❌ Error saving to database: {e}")
        raise


# =============================================================================
# Step 4: Print Summary
# =============================================================================

def print_summary(**context):
    """
    Shows a summary of what the pipeline did.
    Useful for demonstrations and debugging.
    """
    # Get results from previous tasks
    ti = context['task_instance']
    generated = ti.xcom_pull(task_ids='generate_data')
    validation_results = ti.xcom_pull(task_ids='validate_data')
    saved = ti.xcom_pull(task_ids='save_to_database')
    
    logger.info("\n" + "="*60)
    logger.info("📊 PIPELINE SUMMARY")
    logger.info("="*60)
    logger.info(f"Generated: {generated} records")
    logger.info(f"Validated: {validation_results['valid']}/{validation_results['total']} valid")
    logger.info(f"Quality Score: {validation_results['quality_score']:.1f}%")
    logger.info(f"Saved to DB: {saved} records")
    logger.info("="*60 + "\n")
    
    return "Pipeline completed successfully! 🎉"


# =============================================================================
# Define the DAG (Workflow)
# =============================================================================

# DAG configuration
default_args = {
    'owner': 'phoenix',
    'depends_on_past': False,
    'email_on_failure': False,
    'retries': 2,  # Try 2 more times if something fails
    'retry_delay': timedelta(minutes=2),
}

# Create the DAG
with DAG(
    dag_id='simple_etl_dag',  # Name that appears in Airflow UI
    default_args=default_args,
    description='Simple ETL pipeline for learning - processes sensor data',
    schedule_interval='@hourly',  # Run every hour
    start_date=datetime(2024, 1, 1),
    catchup=False,  # Don't run for past dates
    tags=['student', 'etl', 'learning'],  # Tags for organization
) as dag:
    
    # Task 1: Generate data
    task_generate = PythonOperator(
        task_id='generate_data',
        python_callable=generate_sample_data,
    )
    
    # Task 2: Validate data
    task_validate = PythonOperator(
        task_id='validate_data',
        python_callable=validate_data,
    )
    
    # Task 3: Save to database
    task_save = PythonOperator(
        task_id='save_to_database',
        python_callable=save_to_database,
    )
    
    # Task 4: Print summary
    task_summary = PythonOperator(
        task_id='print_summary',
        python_callable=print_summary,
    )
    
    # Define the order: Generate → Validate → Save → Summary
    task_generate >> task_validate >> task_save >> task_summary

# That's it! The DAG is complete and will run automatically every hour.
# You can also trigger it manually from the Airflow UI.
