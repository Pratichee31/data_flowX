"""
Pandas-based Data Validation

Quick validation checks using Pandas for data quality assessment,
including null checks, range validation, and outlier detection.
"""

import logging
from datetime import datetime
from typing import Dict, List, Optional, Tuple, Any
from dataclasses import dataclass, field, asdict

import pandas as pd
import numpy as np

from dataflowx.config import validation_config

logger = logging.getLogger(__name__)


@dataclass
class ValidationResult:
    """Result of a single validation check."""
    check_name: str
    passed: bool
    column: Optional[str] = None
    total_records: int = 0
    failed_records: int = 0
    threshold: Optional[float] = None
    actual_value: Optional[float] = None
    details: Dict = field(default_factory=dict)
    
    def to_dict(self) -> Dict:
        return asdict(self)


@dataclass
class ValidationReport:
    """Complete validation report for a dataset."""
    batch_id: str
    data_type: str
    timestamp: str
    total_records: int
    valid_records: int
    invalid_records: int
    reliability_score: float
    checks: List[ValidationResult]
    anomalies_detected: List[Dict]
    
    def to_dict(self) -> Dict:
        return {
            **asdict(self),
            "checks": [c.to_dict() for c in self.checks]
        }
    
    @property
    def all_passed(self) -> bool:
        return all(c.passed for c in self.checks)


class PandasValidator:
    """
    Pandas-based data validator for quick data quality checks.
    
    Validation types:
    - Null percentage checks
    - Range validation for numeric fields
    - Outlier detection using Z-score or IQR
    - Schema validation
    - Uniqueness checks
    
    Example usage:
        validator = PandasValidator()
        report = validator.validate_iot_data(df, batch_id="abc123")
        print(f"Reliability: {report.reliability_score:.2%}")
    """
    
    def __init__(
        self,
        null_threshold: float = validation_config.null_threshold,
        zscore_threshold: float = validation_config.zscore_threshold
    ):
        """
        Initialize validator.
        
        Args:
            null_threshold: Maximum allowed null percentage (0-1)
            zscore_threshold: Z-score threshold for outlier detection
        """
        self.null_threshold = null_threshold
        self.zscore_threshold = zscore_threshold
        
        logger.info(
            f"PandasValidator initialized: null_threshold={null_threshold}, "
            f"zscore_threshold={zscore_threshold}"
        )
    
    def check_null_percentage(
        self,
        df: pd.DataFrame,
        column: str,
        threshold: Optional[float] = None
    ) -> ValidationResult:
        """
        Check if null percentage is within threshold.
        
        Args:
            df: DataFrame to check
            column: Column name
            threshold: Maximum null percentage (uses default if not provided)
            
        Returns:
            ValidationResult
        """
        if column not in df.columns:
            return ValidationResult(
                check_name="null_percentage",
                passed=False,
                column=column,
                details={"error": f"Column '{column}' not found"}
            )
        
        threshold = threshold or self.null_threshold
        null_count = df[column].isna().sum()
        total = len(df)
        null_pct = null_count / total if total > 0 else 0.0
        
        return ValidationResult(
            check_name="null_percentage",
            passed=null_pct <= threshold,
            column=column,
            total_records=total,
            failed_records=null_count,
            threshold=threshold,
            actual_value=null_pct,
            details={
                "null_count": int(null_count),
                "null_percentage": round(null_pct, 4)
            }
        )
    
    def check_range(
        self,
        df: pd.DataFrame,
        column: str,
        min_value: float,
        max_value: float
    ) -> ValidationResult:
        """
        Check if values are within expected range.
        
        Args:
            df: DataFrame to check
            column: Column name
            min_value: Minimum valid value
            max_value: Maximum valid value
            
        Returns:
            ValidationResult
        """
        if column not in df.columns:
            return ValidationResult(
                check_name="range_check",
                passed=False,
                column=column,
                details={"error": f"Column '{column}' not found"}
            )
        
        # Skip nulls for range check
        non_null = df[column].dropna()
        total = len(non_null)
        
        if total == 0:
            return ValidationResult(
                check_name="range_check",
                passed=True,
                column=column,
                total_records=0,
                details={"note": "No non-null values to check"}
            )
        
        out_of_range = (non_null < min_value) | (non_null > max_value)
        failed_count = out_of_range.sum()
        
        return ValidationResult(
            check_name="range_check",
            passed=failed_count == 0,
            column=column,
            total_records=total,
            failed_records=int(failed_count),
            threshold=0,  # Expect 0 out of range
            actual_value=failed_count / total if total > 0 else 0,
            details={
                "min_allowed": min_value,
                "max_allowed": max_value,
                "actual_min": float(non_null.min()),
                "actual_max": float(non_null.max()),
                "out_of_range_count": int(failed_count)
            }
        )
    
    def detect_outliers_zscore(
        self,
        df: pd.DataFrame,
        column: str,
        threshold: Optional[float] = None
    ) -> Tuple[ValidationResult, pd.Series]:
        """
        Detect outliers using Z-score method.
        
        Args:
            df: DataFrame to check
            column: Column name
            threshold: Z-score threshold
            
        Returns:
            Tuple of (ValidationResult, Series of outlier flags)
        """
        if column not in df.columns:
            return ValidationResult(
                check_name="zscore_outliers",
                passed=False,
                column=column,
                details={"error": f"Column '{column}' not found"}
            ), pd.Series(dtype=bool)
        
        threshold = threshold or self.zscore_threshold
        
        # Calculate Z-scores
        values = df[column].dropna()
        if len(values) == 0 or values.std() == 0:
            return ValidationResult(
                check_name="zscore_outliers",
                passed=True,
                column=column,
                total_records=0,
                details={"note": "Insufficient data for Z-score"}
            ), pd.Series(False, index=df.index)
        
        mean = values.mean()
        std = values.std()
        
        z_scores = (df[column] - mean) / std
        outliers = z_scores.abs() > threshold
        outlier_count = outliers.sum()
        
        return ValidationResult(
            check_name="zscore_outliers",
            passed=True,  # Outlier detection is informational
            column=column,
            total_records=len(values),
            failed_records=int(outlier_count),
            threshold=threshold,
            actual_value=outlier_count / len(values) if len(values) > 0 else 0,
            details={
                "mean": round(float(mean), 4),
                "std": round(float(std), 4),
                "outlier_count": int(outlier_count),
                "outlier_percentage": round(outlier_count / len(values) * 100, 2) if len(values) > 0 else 0
            }
        ), outliers
    
    def detect_outliers_iqr(
        self,
        df: pd.DataFrame,
        column: str,
        multiplier: float = 1.5
    ) -> Tuple[ValidationResult, pd.Series]:
        """
        Detect outliers using IQR method.
        
        Args:
            df: DataFrame to check
            column: Column name
            multiplier: IQR multiplier for bounds
            
        Returns:
            Tuple of (ValidationResult, Series of outlier flags)
        """
        if column not in df.columns:
            return ValidationResult(
                check_name="iqr_outliers",
                passed=False,
                column=column,
                details={"error": f"Column '{column}' not found"}
            ), pd.Series(dtype=bool)
        
        values = df[column].dropna()
        if len(values) == 0:
            return ValidationResult(
                check_name="iqr_outliers",
                passed=True,
                column=column,
                total_records=0,
                details={"note": "No data for IQR calculation"}
            ), pd.Series(False, index=df.index)
        
        q1 = values.quantile(0.25)
        q3 = values.quantile(0.75)
        iqr = q3 - q1
        lower_bound = q1 - multiplier * iqr
        upper_bound = q3 + multiplier * iqr
        
        outliers = (df[column] < lower_bound) | (df[column] > upper_bound)
        outlier_count = outliers.sum()
        
        return ValidationResult(
            check_name="iqr_outliers",
            passed=True,
            column=column,
            total_records=len(values),
            failed_records=int(outlier_count),
            details={
                "q1": round(float(q1), 4),
                "q3": round(float(q3), 4),
                "iqr": round(float(iqr), 4),
                "lower_bound": round(float(lower_bound), 4),
                "upper_bound": round(float(upper_bound), 4),
                "outlier_count": int(outlier_count)
            }
        ), outliers
    
    def check_uniqueness(
        self,
        df: pd.DataFrame,
        column: str
    ) -> ValidationResult:
        """
        Check if values in a column are unique.
        
        Args:
            df: DataFrame to check
            column: Column name
            
        Returns:
            ValidationResult
        """
        if column not in df.columns:
            return ValidationResult(
                check_name="uniqueness",
                passed=False,
                column=column,
                details={"error": f"Column '{column}' not found"}
            )
        
        total = len(df)
        unique_count = df[column].nunique()
        duplicate_count = total - unique_count
        
        return ValidationResult(
            check_name="uniqueness",
            passed=duplicate_count == 0,
            column=column,
            total_records=total,
            failed_records=duplicate_count,
            details={
                "unique_count": unique_count,
                "duplicate_count": duplicate_count,
                "uniqueness_ratio": unique_count / total if total > 0 else 0
            }
        )
    
    def check_row_count(
        self,
        df: pd.DataFrame,
        min_count: int = validation_config.min_row_count
    ) -> ValidationResult:
        """
        Check if row count meets minimum threshold.
        
        Args:
            df: DataFrame to check
            min_count: Minimum required rows
            
        Returns:
            ValidationResult
        """
        total = len(df)
        
        return ValidationResult(
            check_name="row_count",
            passed=total >= min_count,
            total_records=total,
            threshold=min_count,
            actual_value=total,
            details={
                "min_required": min_count,
                "actual_count": total
            }
        )
    
    def validate_iot_data(
        self,
        df: pd.DataFrame,
        batch_id: str
    ) -> ValidationReport:
        """
        Run all validations on IoT data.
        
        Args:
            df: IoT DataFrame
            batch_id: Batch identifier
            
        Returns:
            ValidationReport
        """
        checks = []
        anomalies = []
        
        # Row count check
        checks.append(self.check_row_count(df))
        
        # Null checks
        for col in ["device_id", "timestamp", "reading_id"]:
            if col in df.columns:
                checks.append(self.check_null_percentage(df, col, threshold=0.0))
        
        for col in ["temperature", "humidity", "battery_level"]:
            if col in df.columns:
                checks.append(self.check_null_percentage(df, col))
        
        # Range checks
        if "temperature" in df.columns:
            checks.append(self.check_range(
                df, "temperature",
                validation_config.temp_min, validation_config.temp_max
            ))
        
        if "humidity" in df.columns:
            checks.append(self.check_range(
                df, "humidity",
                validation_config.humidity_min, validation_config.humidity_max
            ))
        
        if "battery_level" in df.columns:
            checks.append(self.check_range(
                df, "battery_level",
                validation_config.battery_min, validation_config.battery_max
            ))
        
        # Uniqueness check
        if "reading_id" in df.columns:
            checks.append(self.check_uniqueness(df, "reading_id"))
        
        # Outlier detection
        for col in ["temperature", "humidity"]:
            if col in df.columns:
                result, outlier_mask = self.detect_outliers_zscore(df, col)
                checks.append(result)
                
                # Record anomalous rows
                if outlier_mask.any():
                    outlier_rows = df[outlier_mask][[col, "device_id", "timestamp"]].head(10)
                    anomalies.append({
                        "type": "zscore_outlier",
                        "column": col,
                        "count": int(outlier_mask.sum()),
                        "samples": outlier_rows.to_dict(orient="records")
                    })
        
        # Calculate overall validity
        total = len(df)
        invalid_mask = pd.Series(False, index=df.index)
        
        # Mark invalid based on range checks
        if "temperature" in df.columns:
            invalid_mask |= (df["temperature"] < validation_config.temp_min) | \
                           (df["temperature"] > validation_config.temp_max)
        if "humidity" in df.columns:
            invalid_mask |= (df["humidity"] < validation_config.humidity_min) | \
                           (df["humidity"] > validation_config.humidity_max)
        
        invalid_count = invalid_mask.sum()
        valid_count = total - invalid_count
        reliability = valid_count / total if total > 0 else 0.0
        
        report = ValidationReport(
            batch_id=batch_id,
            data_type="iot",
            timestamp=datetime.utcnow().isoformat(),
            total_records=total,
            valid_records=valid_count,
            invalid_records=invalid_count,
            reliability_score=reliability,
            checks=checks,
            anomalies_detected=anomalies
        )
        
        logger.info(
            f"IoT validation complete: {valid_count}/{total} valid "
            f"(reliability: {reliability:.2%})"
        )
        
        return report
    
    def validate_business_data(
        self,
        df: pd.DataFrame,
        batch_id: str
    ) -> ValidationReport:
        """
        Run all validations on business/order data.
        
        Args:
            df: Orders DataFrame
            batch_id: Batch identifier
            
        Returns:
            ValidationReport
        """
        checks = []
        anomalies = []
        
        # Row count check
        checks.append(self.check_row_count(df))
        
        # Null checks for required fields
        for col in ["order_id", "customer_id", "created_at"]:
            if col in df.columns:
                checks.append(self.check_null_percentage(df, col, threshold=0.0))
        
        # Range check for order amount
        if "order_amount" in df.columns:
            checks.append(self.check_range(
                df, "order_amount",
                validation_config.order_amount_min, validation_config.order_amount_max
            ))
        
        # Positive items count
        if "items_count" in df.columns:
            invalid_items = df["items_count"] <= 0
            checks.append(ValidationResult(
                check_name="positive_items",
                passed=not invalid_items.any(),
                column="items_count",
                total_records=len(df),
                failed_records=int(invalid_items.sum()),
                details={"invalid_count": int(invalid_items.sum())}
            ))
        
        # Uniqueness check
        if "order_id" in df.columns:
            checks.append(self.check_uniqueness(df, "order_id"))
        
        # Outlier detection for order amounts
        if "order_amount" in df.columns:
            result, outlier_mask = self.detect_outliers_iqr(df, "order_amount")
            checks.append(result)
            
            if outlier_mask.any():
                outlier_rows = df[outlier_mask][["order_amount", "order_id", "customer_id"]].head(10)
                anomalies.append({
                    "type": "iqr_outlier",
                    "column": "order_amount",
                    "count": int(outlier_mask.sum()),
                    "samples": outlier_rows.to_dict(orient="records")
                })
        
        # Calculate overall validity
        total = len(df)
        invalid_mask = pd.Series(False, index=df.index)
        
        if "order_amount" in df.columns:
            invalid_mask |= (df["order_amount"].isna()) | \
                           (df["order_amount"] <= 0) | \
                           (df["order_amount"] > validation_config.order_amount_max)
        if "items_count" in df.columns:
            invalid_mask |= df["items_count"] <= 0
        
        invalid_count = invalid_mask.sum()
        valid_count = total - invalid_count
        reliability = valid_count / total if total > 0 else 0.0
        
        report = ValidationReport(
            batch_id=batch_id,
            data_type="business",
            timestamp=datetime.utcnow().isoformat(),
            total_records=total,
            valid_records=valid_count,
            invalid_records=invalid_count,
            reliability_score=reliability,
            checks=checks,
            anomalies_detected=anomalies
        )
        
        logger.info(
            f"Business validation complete: {valid_count}/{total} valid "
            f"(reliability: {reliability:.2%})"
        )
        
        return report


def calculate_reliability_score(
    valid_records: int,
    total_records: int
) -> float:
    """Calculate reliability score."""
    if total_records == 0:
        return 0.0
    return valid_records / total_records


if __name__ == "__main__":
    # Example usage
    import json
    from dataflowx.io.iot_generator import IoTDataGenerator
    from dataflowx.io.business_generator import BusinessDataGenerator
    
    print("Testing Pandas Validator...")
    
    # Generate test data
    iot_gen = IoTDataGenerator(num_devices=100, anomaly_rate=0.05, seed=42)
    iot_df = iot_gen.generate_batch_dataframe(batch_size=1000)
    
    # Validate
    validator = PandasValidator()
    report = validator.validate_iot_data(iot_df, batch_id="test_001")
    
    print(f"\n=== IoT Validation Report ===")
    print(f"Total records: {report.total_records}")
    print(f"Valid records: {report.valid_records}")
    print(f"Reliability: {report.reliability_score:.2%}")
    print(f"All checks passed: {report.all_passed}")
    print(f"\nChecks:")
    for check in report.checks:
        status = "✓" if check.passed else "✗"
        print(f"  {status} {check.check_name} ({check.column}): {check.details}")
    
    if report.anomalies_detected:
        print(f"\nAnomalies detected: {len(report.anomalies_detected)}")
