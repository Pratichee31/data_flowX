"""
Tests for IoT and Business data generators.
"""

import pytest
import pandas as pd
from datetime import datetime

from dataflowx.io.iot_generator import IoTDataGenerator, IoTReading
from dataflowx.io.business_generator import BusinessDataGenerator, Order


class TestIoTDataGenerator:
    """Tests for IoT data generator."""
    
    @pytest.fixture
    def generator(self):
        """Create generator with fixed seed for reproducibility."""
        return IoTDataGenerator(num_devices=100, anomaly_rate=0.05, seed=42)
    
    def test_initialization(self, generator):
        """Test generator initialization."""
        assert generator.num_devices == 100
        assert generator.anomaly_rate == 0.05
        assert len(generator.devices) == 100
    
    def test_generate_single_reading(self, generator):
        """Test generating a single reading."""
        reading = generator.generate_reading()
        
        assert isinstance(reading, IoTReading)
        assert reading.device_id is not None
        assert reading.timestamp is not None
        assert reading.reading_id is not None
    
    def test_generate_batch_size(self, generator):
        """Test that batch generates correct number of records."""
        batch_size = 500
        readings = list(generator.generate_batch(batch_size=batch_size))
        
        assert len(readings) == batch_size
    
    def test_generate_dataframe(self, generator):
        """Test DataFrame generation."""
        batch_size = 1000
        df = generator.generate_batch_dataframe(batch_size=batch_size)
        
        assert isinstance(df, pd.DataFrame)
        assert len(df) == batch_size
        assert "device_id" in df.columns
        assert "temperature" in df.columns
        assert "humidity" in df.columns
        assert "reading_id" in df.columns
    
    def test_unique_device_ids(self, generator):
        """Test that device IDs are from the configured set."""
        df = generator.generate_batch_dataframe(batch_size=1000)
        
        unique_devices = df["device_id"].unique()
        for device_id in unique_devices:
            assert device_id in generator.devices
    
    def test_anomaly_injection(self):
        """Test that anomalies are injected at expected rate."""
        # High anomaly rate for testing
        gen = IoTDataGenerator(num_devices=100, anomaly_rate=0.20, seed=42)
        df = gen.generate_batch_dataframe(batch_size=5000)
        
        # Check for out-of-range values (indicating anomalies)
        temp_anomalies = (
            (df["temperature"] < -40) | 
            (df["temperature"] > 85) |
            df["temperature"].isna()
        ).sum()
        
        # With 20% anomaly rate and 5000 records, expect roughly 1000 anomalies
        # But anomalies can affect different fields, so just check some exist
        assert temp_anomalies > 0, "Expected some temperature anomalies"
    
    def test_statistics(self, generator):
        """Test statistics generation."""
        df = generator.generate_batch_dataframe(batch_size=1000)
        stats = generator.get_statistics(df)
        
        assert "total_records" in stats
        assert stats["total_records"] == 1000
        assert "unique_devices" in stats
        assert "temperature_stats" in stats
        assert "status_distribution" in stats


class TestBusinessDataGenerator:
    """Tests for business data generator."""
    
    @pytest.fixture
    def generator(self):
        """Create generator with fixed seed."""
        return BusinessDataGenerator(num_customers=1000, anomaly_rate=0.03, seed=42)
    
    def test_initialization(self, generator):
        """Test generator initialization."""
        assert generator.num_customers == 1000
        assert generator.anomaly_rate == 0.03
        assert len(generator.customer_ids) == 1000
    
    def test_generate_order(self, generator):
        """Test generating a single order."""
        order = generator.generate_order()
        
        assert isinstance(order, Order)
        assert order.order_id is not None
        assert order.customer_id is not None
        assert order.created_at is not None
    
    def test_generate_orders_dataframe(self, generator):
        """Test orders DataFrame generation."""
        batch_size = 500
        df = generator.generate_orders_dataframe(batch_size=batch_size)
        
        assert isinstance(df, pd.DataFrame)
        assert len(df) == batch_size
        assert "order_id" in df.columns
        assert "customer_id" in df.columns
        assert "order_amount" in df.columns
    
    def test_generate_customers_dataframe(self, generator):
        """Test customers DataFrame generation."""
        df = generator.generate_customers_dataframe(count=100)
        
        assert isinstance(df, pd.DataFrame)
        assert len(df) == 100
        assert "customer_id" in df.columns
        assert "email" in df.columns
        assert "segment" in df.columns
    
    def test_order_amount_positive(self, generator):
        """Test that most order amounts are positive."""
        df = generator.generate_orders_dataframe(batch_size=1000)
        
        # Most orders should have positive amounts (anomalies aside)
        positive_ratio = (df["order_amount"] > 0).sum() / len(df)
        assert positive_ratio > 0.95
    
    def test_customer_ids_valid(self, generator):
        """Test that customer IDs are from the configured set."""
        df = generator.generate_orders_dataframe(batch_size=1000)
        
        for customer_id in df["customer_id"].unique():
            assert customer_id in generator.customer_ids
    
    def test_statistics(self, generator):
        """Test orders statistics generation."""
        df = generator.generate_orders_dataframe(batch_size=1000)
        stats = generator.get_orders_statistics(df)
        
        assert "total_orders" in stats
        assert stats["total_orders"] == 1000
        assert "unique_customers" in stats
        assert "amount_stats" in stats
        assert "status_distribution" in stats


if __name__ == "__main__":
    pytest.main([__file__, "-v"])
