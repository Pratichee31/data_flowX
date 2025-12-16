"""
Tests for data validation modules.
"""

import pytest
import pandas as pd
import numpy as np

from dataflowx.validation.pandas_checks import (
    PandasValidator, ValidationResult, ValidationReport
)
from dataflowx.validation.great_expectations_checks import (
    GEValidator, GEValidationResult, GEValidationSuite
)
from dataflowx.io.iot_generator import IoTDataGenerator
from dataflowx.io.business_generator import BusinessDataGenerator


class TestPandasValidator:
    """Tests for Pandas-based validator."""
    
    @pytest.fixture
    def validator(self):
        """Create validator instance."""
        return PandasValidator(null_threshold=0.05, zscore_threshold=3.0)
    
    @pytest.fixture
    def sample_iot_df(self):
        """Create sample IoT DataFrame."""
        gen = IoTDataGenerator(num_devices=50, anomaly_rate=0.0, seed=42)
        return gen.generate_batch_dataframe(batch_size=500)
    
    @pytest.fixture
    def sample_business_df(self):
        """Create sample business DataFrame."""
        gen = BusinessDataGenerator(num_customers=100, anomaly_rate=0.0, seed=42)
        return gen.generate_orders_dataframe(batch_size=500)
    
    def test_check_null_percentage_pass(self, validator):
        """Test null check passes with low null percentage."""
        df = pd.DataFrame({"col": [1, 2, 3, 4, 5, None]})
        result = validator.check_null_percentage(df, "col", threshold=0.2)
        
        assert result.passed
        assert result.total_records == 6
        assert result.failed_records == 1
    
    def test_check_null_percentage_fail(self, validator):
        """Test null check fails with high null percentage."""
        df = pd.DataFrame({"col": [1, None, None, None, None]})
        result = validator.check_null_percentage(df, "col", threshold=0.5)
        
        assert not result.passed
    
    def test_check_range_pass(self, validator):
        """Test range check passes."""
        df = pd.DataFrame({"temp": [20.0, 25.0, 30.0, 35.0]})
        result = validator.check_range(df, "temp", min_value=0, max_value=50)
        
        assert result.passed
        assert result.failed_records == 0
    
    def test_check_range_fail(self, validator):
        """Test range check fails with out-of-range values."""
        df = pd.DataFrame({"temp": [20.0, 25.0, 100.0, -50.0]})
        result = validator.check_range(df, "temp", min_value=0, max_value=50)
        
        assert not result.passed
        assert result.failed_records == 2
    
    def test_detect_outliers_zscore(self, validator):
        """Test Z-score outlier detection."""
        # Create data with clear outliers
        normal_data = np.random.normal(50, 5, 100)
        outliers = [150, -50, 200]  # Clear outliers
        data = list(normal_data) + outliers
        
        df = pd.DataFrame({"values": data})
        result, outlier_mask = validator.detect_outliers_zscore(df, "values")
        
        assert outlier_mask.sum() >= len(outliers)
    
    def test_check_uniqueness_pass(self, validator):
        """Test uniqueness check passes."""
        df = pd.DataFrame({"id": ["a", "b", "c", "d"]})
        result = validator.check_uniqueness(df, "id")
        
        assert result.passed
        assert result.details["duplicate_count"] == 0
    
    def test_check_uniqueness_fail(self, validator):
        """Test uniqueness check fails with duplicates."""
        df = pd.DataFrame({"id": ["a", "b", "a", "c"]})
        result = validator.check_uniqueness(df, "id")
        
        assert not result.passed
        assert result.details["duplicate_count"] == 1
    
    def test_check_row_count(self, validator):
        """Test row count check."""
        df = pd.DataFrame({"col": range(50)})
        
        result_pass = validator.check_row_count(df, min_count=10)
        assert result_pass.passed
        
        result_fail = validator.check_row_count(df, min_count=100)
        assert not result_fail.passed
    
    def test_validate_iot_data(self, validator, sample_iot_df):
        """Test full IoT validation."""
        report = validator.validate_iot_data(sample_iot_df, batch_id="test_001")
        
        assert isinstance(report, ValidationReport)
        assert report.batch_id == "test_001"
        assert report.data_type == "iot"
        assert report.total_records == 500
        assert len(report.checks) > 0
        # With no anomalies, should have high reliability
        assert report.reliability_score > 0.9
    
    def test_validate_business_data(self, validator, sample_business_df):
        """Test full business validation."""
        report = validator.validate_business_data(sample_business_df, batch_id="test_002")
        
        assert isinstance(report, ValidationReport)
        assert report.batch_id == "test_002"
        assert report.data_type == "business"
        assert report.total_records == 500
        assert len(report.checks) > 0


class TestGEValidator:
    """Tests for Great Expectations-based validator."""
    
    @pytest.fixture
    def validator(self):
        """Create GE validator instance."""
        return GEValidator(output_dir="/tmp/ge_test_output")
    
    @pytest.fixture
    def sample_df(self):
        """Create sample DataFrame."""
        return pd.DataFrame({
            "id": range(100),
            "value": np.random.uniform(0, 100, 100),
            "category": np.random.choice(["A", "B", "C"], 100),
            "nullable": [1] * 95 + [None] * 5
        })
    
    def test_expect_column_values_to_be_between(self, validator, sample_df):
        """Test range expectation."""
        result = validator.expect_column_values_to_be_between(
            sample_df, "value", min_value=0, max_value=100
        )
        
        assert isinstance(result, GEValidationResult)
        assert result.success
    
    def test_expect_column_values_to_not_be_null(self, validator, sample_df):
        """Test not null expectation."""
        # Should pass with mostly=0.9 (95% non-null)
        result = validator.expect_column_values_to_not_be_null(
            sample_df, "nullable", mostly=0.9
        )
        assert result.success
        
        # Should fail with mostly=0.99
        result = validator.expect_column_values_to_not_be_null(
            sample_df, "nullable", mostly=0.99
        )
        assert not result.success
    
    def test_expect_column_values_to_be_unique(self, validator, sample_df):
        """Test uniqueness expectation."""
        result = validator.expect_column_values_to_be_unique(sample_df, "id")
        assert result.success
        
        # With duplicates
        df_with_dups = sample_df.copy()
        df_with_dups.loc[0, "id"] = df_with_dups.loc[1, "id"]
        result = validator.expect_column_values_to_be_unique(df_with_dups, "id")
        assert not result.success
    
    def test_expect_table_row_count_to_be_between(self, validator, sample_df):
        """Test row count expectation."""
        result = validator.expect_table_row_count_to_be_between(
            sample_df, min_value=50, max_value=150
        )
        assert result.success
        
        result = validator.expect_table_row_count_to_be_between(
            sample_df, min_value=200
        )
        assert not result.success
    
    def test_expect_column_values_to_be_in_set(self, validator, sample_df):
        """Test set membership expectation."""
        result = validator.expect_column_values_to_be_in_set(
            sample_df, "category", value_set=["A", "B", "C"]
        )
        assert result.success
        
        result = validator.expect_column_values_to_be_in_set(
            sample_df, "category", value_set=["A", "B"]
        )
        assert not result.success
    
    def test_validate_iot_batch(self, validator):
        """Test full IoT validation suite."""
        gen = IoTDataGenerator(num_devices=50, anomaly_rate=0.02, seed=42)
        df = gen.generate_batch_dataframe(batch_size=500)
        
        suite = validator.validate_iot_batch(df, batch_id="ge_test_001")
        
        assert isinstance(suite, GEValidationSuite)
        assert suite.batch_id == "ge_test_001"
        assert suite.data_type == "iot"
        assert len(suite.results) > 0
        assert "evaluated_expectations" in suite.statistics
    
    def test_validate_business_batch(self, validator):
        """Test full business validation suite."""
        gen = BusinessDataGenerator(num_customers=100, anomaly_rate=0.02, seed=42)
        df = gen.generate_orders_dataframe(batch_size=500)
        
        suite = validator.validate_business_batch(df, batch_id="ge_test_002")
        
        assert isinstance(suite, GEValidationSuite)
        assert suite.batch_id == "ge_test_002"
        assert suite.data_type == "business"


if __name__ == "__main__":
    pytest.main([__file__, "-v"])
