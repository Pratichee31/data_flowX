"""
IoT Data Generator

Generates simulated IoT device telemetry data including temperature, humidity,
battery levels, and location data. Includes configurable anomaly injection
for testing data validation pipelines.

This generator is designed to scale to 5M+ records/day with proper parameterization.
"""

import uuid
import random
import json
from datetime import datetime, timedelta
from typing import Generator, Optional
from dataclasses import dataclass, asdict
import pandas as pd

from dataflowx.config import batch_config, validation_config

# Default values for demo/testing (used in __main__ block)
DEFAULT_DEMO_DEVICES = 100
DEFAULT_DEMO_ANOMALY_RATE = 0.05
DEFAULT_DEMO_SEED = 42
DEFAULT_DEMO_BATCH_SIZE = 1000


@dataclass
class IoTReading:
    """Represents a single IoT device reading."""
    device_id: str
    timestamp: str
    temperature: Optional[float]
    humidity: Optional[float]
    battery_level: Optional[float]
    latitude: Optional[float]
    longitude: Optional[float]
    status: str
    reading_id: str
    
    def to_dict(self) -> dict:
        """Convert to dictionary."""
        return asdict(self)


class IoTDataGenerator:
    """
    Generates simulated IoT sensor data with configurable anomalies.
    
    Design for scale:
    - With default settings: ~1.44M records/day (10K records/batch * 6 batches/hour * 24 hours)
    - Can easily scale to 5M+/day by adjusting batch_size or batches_per_hour
    - Memory efficient: generates data in streaming fashion
    
    Example usage:
        generator = IoTDataGenerator(num_devices=1000)
        batch = generator.generate_batch(batch_size=10000)
        df = generator.generate_batch_dataframe(batch_size=10000)
    """
    
    # Device statuses
    STATUSES = ["active", "idle", "maintenance", "error", "offline"]
    STATUS_WEIGHTS = [0.70, 0.15, 0.05, 0.05, 0.05]
    
    # Geographic boundaries (US approximate)
    LAT_MIN, LAT_MAX = 25.0, 49.0
    LON_MIN, LON_MAX = -125.0, -67.0
    
    def __init__(
        self,
        num_devices: int = batch_config.iot_devices_count,
        anomaly_rate: float = batch_config.iot_anomaly_rate,
        seed: Optional[int] = None
    ):
        """
        Initialize IoT data generator.
        
        Args:
            num_devices: Number of unique devices to simulate
            anomaly_rate: Probability of generating anomalous readings (0.0-1.0)
            seed: Random seed for reproducibility
        """
        self.num_devices = num_devices
        self.anomaly_rate = anomaly_rate
        
        if seed is not None:
            random.seed(seed)
        
        # Pre-generate device IDs and their base locations
        self.devices = self._initialize_devices()
    
    def _initialize_devices(self) -> dict:
        """Initialize device metadata with fixed locations."""
        devices = {}
        for i in range(self.num_devices):
            device_id = f"IOT-{i:06d}"
            devices[device_id] = {
                "base_lat": random.uniform(self.LAT_MIN, self.LAT_MAX),
                "base_lon": random.uniform(self.LON_MIN, self.LON_MAX),
                "device_type": random.choice(["sensor_v1", "sensor_v2", "gateway"]),
            }
        return devices
    
    def _generate_normal_reading(
        self,
        device_id: str,
        timestamp: datetime
    ) -> IoTReading:
        """Generate a normal (non-anomalous) reading."""
        device = self.devices[device_id]
        
        # Normal temperature: 15-35°C with some variation
        temperature = random.gauss(25.0, 5.0)
        temperature = max(validation_config.temp_warning_min, 
                         min(validation_config.temp_warning_max, temperature))
        
        # Normal humidity: 30-70%
        humidity = random.gauss(50.0, 10.0)
        humidity = max(20.0, min(80.0, humidity))
        
        # Battery slowly depletes over time (simulated)
        hour_of_day = timestamp.hour
        battery_level = max(10.0, 100.0 - random.uniform(0, 30) - (hour_of_day * 0.5))
        
        # Small location drift from base
        latitude = device["base_lat"] + random.gauss(0, 0.001)
        longitude = device["base_lon"] + random.gauss(0, 0.001)
        
        # Status based on weights
        status = random.choices(self.STATUSES, self.STATUS_WEIGHTS)[0]
        
        return IoTReading(
            device_id=device_id,
            timestamp=timestamp.isoformat(),
            temperature=round(temperature, 2),
            humidity=round(humidity, 2),
            battery_level=round(battery_level, 2),
            latitude=round(latitude, 6),
            longitude=round(longitude, 6),
            status=status,
            reading_id=str(uuid.uuid4())
        )
    
    def _inject_anomaly(self, reading: IoTReading) -> IoTReading:
        """Inject anomalies into a reading for validation testing."""
        anomaly_type = random.choice([
            "spike_temp", "spike_humidity", "null_temp", "null_humidity",
            "invalid_range", "missing_location", "extreme_battery"
        ])
        
        if anomaly_type == "spike_temp":
            # Sudden temperature spike
            reading.temperature = random.choice([
                random.uniform(-50, -45),  # Too cold
                random.uniform(90, 120)    # Too hot
            ])
        elif anomaly_type == "spike_humidity":
            # Invalid humidity
            reading.humidity = random.choice([-10.0, 110.0, 150.0])
        elif anomaly_type == "null_temp":
            reading.temperature = None
        elif anomaly_type == "null_humidity":
            reading.humidity = None
        elif anomaly_type == "invalid_range":
            reading.temperature = random.uniform(100, 200)
            reading.humidity = random.uniform(-50, -10)
        elif anomaly_type == "missing_location":
            reading.latitude = None
            reading.longitude = None
        elif anomaly_type == "extreme_battery":
            reading.battery_level = random.choice([-5.0, 150.0])
        
        return reading
    
    def generate_reading(
        self,
        timestamp: Optional[datetime] = None
    ) -> IoTReading:
        """
        Generate a single IoT reading.
        
        Args:
            timestamp: Timestamp for the reading (defaults to now)
            
        Returns:
            IoTReading object
        """
        if timestamp is None:
            timestamp = datetime.utcnow()
        
        device_id = random.choice(list(self.devices.keys()))
        reading = self._generate_normal_reading(device_id, timestamp)
        
        # Inject anomaly based on configured rate
        if random.random() < self.anomaly_rate:
            reading = self._inject_anomaly(reading)
        
        return reading
    
    def generate_batch(
        self,
        batch_size: int = batch_config.iot_records_per_batch,
        start_time: Optional[datetime] = None,
        time_spread_minutes: int = 10
    ) -> Generator[IoTReading, None, None]:
        """
        Generate a batch of IoT readings as a generator (memory efficient).
        
        Args:
            batch_size: Number of readings to generate
            start_time: Starting timestamp (defaults to now)
            time_spread_minutes: Spread readings over this many minutes
            
        Yields:
            IoTReading objects
        """
        if start_time is None:
            start_time = datetime.utcnow()
        
        for i in range(batch_size):
            # Spread timestamps across the time window
            time_offset = timedelta(
                seconds=random.uniform(0, time_spread_minutes * 60)
            )
            timestamp = start_time + time_offset
            yield self.generate_reading(timestamp)
    
    def generate_batch_dataframe(
        self,
        batch_size: int = batch_config.iot_records_per_batch,
        start_time: Optional[datetime] = None,
        time_spread_minutes: int = 10
    ) -> pd.DataFrame:
        """
        Generate a batch of IoT readings as a Pandas DataFrame.
        
        Args:
            batch_size: Number of readings to generate
            start_time: Starting timestamp (defaults to now)
            time_spread_minutes: Spread readings over this many minutes
            
        Returns:
            Pandas DataFrame with IoT readings
        """
        readings = list(self.generate_batch(batch_size, start_time, time_spread_minutes))
        return pd.DataFrame([r.to_dict() for r in readings])
    
    def generate_batch_json(
        self,
        batch_size: int = batch_config.iot_records_per_batch,
        start_time: Optional[datetime] = None
    ) -> str:
        """Generate batch as JSON string."""
        readings = list(self.generate_batch(batch_size, start_time))
        return json.dumps([r.to_dict() for r in readings], indent=2)
    
    def get_statistics(self, df: pd.DataFrame) -> dict:
        """
        Get statistics about a generated batch.
        
        Args:
            df: DataFrame of IoT readings
            
        Returns:
            Dictionary with batch statistics
        """
        stats = {
            "total_records": len(df),
            "unique_devices": df["device_id"].nunique(),
            "null_temperature_count": df["temperature"].isna().sum(),
            "null_humidity_count": df["humidity"].isna().sum(),
            "null_location_count": df["latitude"].isna().sum(),
            "temperature_stats": {
                "min": df["temperature"].min(),
                "max": df["temperature"].max(),
                "mean": df["temperature"].mean(),
                "std": df["temperature"].std(),
            } if not df["temperature"].isna().all() else None,
            "status_distribution": df["status"].value_counts().to_dict(),
            "anomaly_indicators": {
                "extreme_temps": len(df[
                    (df["temperature"] < validation_config.temp_min) | 
                    (df["temperature"] > validation_config.temp_max)
                ]),
                "extreme_humidity": len(df[
                    (df["humidity"] < validation_config.humidity_min) | 
                    (df["humidity"] > validation_config.humidity_max)
                ]),
            }
        }
        return stats


if __name__ == "__main__":
    # Example usage and testing using module-level constants
    generator = IoTDataGenerator(
        num_devices=DEFAULT_DEMO_DEVICES,
        anomaly_rate=DEFAULT_DEMO_ANOMALY_RATE,
        seed=DEFAULT_DEMO_SEED
    )
    
    print("Generating sample batch...")
    df = generator.generate_batch_dataframe(batch_size=DEFAULT_DEMO_BATCH_SIZE)
    
    print(f"\nDataFrame shape: {df.shape}")
    print(f"\nFirst 5 records:\n{df.head()}")
    print(f"\nData types:\n{df.dtypes}")
    
    stats = generator.get_statistics(df)
    print(f"\nBatch statistics:\n{json.dumps(stats, indent=2, default=str)}")
    
    # Demonstrate scale calculation
    print(f"\n--- Scale Calculation ---")
    print(f"Records per batch: {batch_config.iot_records_per_batch:,}")
    print(f"Batches per hour: {batch_config.iot_batches_per_hour}")
    print(f"Estimated daily records: {batch_config.estimated_daily_iot_records:,}")
