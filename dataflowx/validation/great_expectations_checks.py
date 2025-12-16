"""
Great Expectations Data Validation

Enterprise-grade data validation using Great Expectations framework
for comprehensive data quality checks and documentation.
"""

import json
import logging
from datetime import datetime
from pathlib import Path
from typing import Dict, List, Optional, Any
from dataclasses import dataclass, field, asdict

import pandas as pd

from dataflowx.config import validation_config

logger = logging.getLogger(__name__)


@dataclass
class GEValidationResult:
    """Result from Great Expectations validation."""
    expectation_type: str
    success: bool
    column: Optional[str]
    kwargs: Dict
    result: Dict
    
    def to_dict(self) -> Dict:
        return asdict(self)


@dataclass
class GEValidationSuite:
    """Complete validation suite results."""
    suite_name: str
    data_type: str
    batch_id: str
    run_time: str
    success: bool
    statistics: Dict
    results: List[GEValidationResult]
    
    def to_dict(self) -> Dict:
        return {
            **asdict(self),
            "results": [r.to_dict() for r in self.results]
        }


class GEValidator:
    """
    Great Expectations-based validator for comprehensive data quality.
    
    This implementation provides a simplified programmatic interface to
    Great Expectations concepts without requiring full GE infrastructure.
    It can be extended to use the full GE framework if needed.
    
    Expectations implemented:
    - expect_column_values_to_be_between
    - expect_column_values_to_not_be_null
    - expect_column_values_to_be_unique
    - expect_table_row_count_to_be_between
    - expect_column_values_to_be_in_set
    - expect_column_value_lengths_to_be_between
    
    Example usage:
        validator = GEValidator()
        suite = validator.validate_iot_batch(df, batch_id="abc123")
        if not suite.success:
            handle_validation_failure(suite)
    """
    
    def __init__(self, output_dir: Optional[str] = None):
        """
        Initialize GE validator.
        
        Args:
            output_dir: Directory for validation results/data docs
        """
        self.output_dir = Path(output_dir) if output_dir else Path("/tmp/ge_output")
        self.output_dir.mkdir(parents=True, exist_ok=True)
        
        logger.info(f"GEValidator initialized with output dir: {self.output_dir}")
    
    def expect_column_values_to_be_between(
        self,
        df: pd.DataFrame,
        column: str,
        min_value: Optional[float] = None,
        max_value: Optional[float] = None,
        mostly: float = 1.0
    ) -> GEValidationResult:
        """
        Expect column values to fall within a range.
        
        Args:
            df: DataFrame to validate
            column: Column name
            min_value: Minimum allowed value
            max_value: Maximum allowed value
            mostly: Proportion that must pass (0-1)
            
        Returns:
            GEValidationResult
        """
        if column not in df.columns:
            return GEValidationResult(
                expectation_type="expect_column_values_to_be_between",
                success=False,
                column=column,
                kwargs={"min_value": min_value, "max_value": max_value, "mostly": mostly},
                result={"error": f"Column '{column}' not found"}
            )
        
        non_null = df[column].dropna()
        total = len(non_null)
        
        if total == 0:
            return GEValidationResult(
                expectation_type="expect_column_values_to_be_between",
                success=True,
                column=column,
                kwargs={"min_value": min_value, "max_value": max_value, "mostly": mostly},
                result={"observed_value": "No non-null values"}
            )
        
        in_range = non_null.copy()
        if min_value is not None:
            in_range = in_range[in_range >= min_value]
        if max_value is not None:
            in_range = in_range[in_range <= max_value]
        
        passing_count = len(in_range)
        passing_ratio = passing_count / total
        success = passing_ratio >= mostly
        
        return GEValidationResult(
            expectation_type="expect_column_values_to_be_between",
            success=success,
            column=column,
            kwargs={"min_value": min_value, "max_value": max_value, "mostly": mostly},
            result={
                "element_count": total,
                "unexpected_count": total - passing_count,
                "unexpected_percent": (1 - passing_ratio) * 100,
                "partial_unexpected_list": non_null[
                    ((non_null < min_value) if min_value else False) |
                    ((non_null > max_value) if max_value else False)
                ].head(20).tolist()
            }
        )
    
    def expect_column_values_to_not_be_null(
        self,
        df: pd.DataFrame,
        column: str,
        mostly: float = 1.0
    ) -> GEValidationResult:
        """
        Expect column values to not be null.
        
        Args:
            df: DataFrame to validate
            column: Column name
            mostly: Proportion that must be non-null (0-1)
            
        Returns:
            GEValidationResult
        """
        if column not in df.columns:
            return GEValidationResult(
                expectation_type="expect_column_values_to_not_be_null",
                success=False,
                column=column,
                kwargs={"mostly": mostly},
                result={"error": f"Column '{column}' not found"}
            )
        
        total = len(df)
        null_count = df[column].isna().sum()
        non_null_ratio = (total - null_count) / total if total > 0 else 0
        success = non_null_ratio >= mostly
        
        return GEValidationResult(
            expectation_type="expect_column_values_to_not_be_null",
            success=success,
            column=column,
            kwargs={"mostly": mostly},
            result={
                "element_count": total,
                "null_count": int(null_count),
                "null_percent": (null_count / total * 100) if total > 0 else 0,
                "unexpected_percent": (null_count / total * 100) if total > 0 else 0
            }
        )
    
    def expect_column_values_to_be_unique(
        self,
        df: pd.DataFrame,
        column: str,
        mostly: float = 1.0
    ) -> GEValidationResult:
        """
        Expect column values to be unique.
        
        Args:
            df: DataFrame to validate
            column: Column name
            mostly: Proportion that must be unique (0-1)
            
        Returns:
            GEValidationResult
        """
        if column not in df.columns:
            return GEValidationResult(
                expectation_type="expect_column_values_to_be_unique",
                success=False,
                column=column,
                kwargs={"mostly": mostly},
                result={"error": f"Column '{column}' not found"}
            )
        
        total = len(df)
        unique_count = df[column].nunique()
        duplicate_count = total - unique_count
        unique_ratio = unique_count / total if total > 0 else 0
        success = unique_ratio >= mostly
        
        # Find duplicate values
        duplicates = df[df.duplicated(subset=[column], keep=False)]
        
        return GEValidationResult(
            expectation_type="expect_column_values_to_be_unique",
            success=success,
            column=column,
            kwargs={"mostly": mostly},
            result={
                "element_count": total,
                "unique_count": unique_count,
                "duplicate_count": duplicate_count,
                "observed_value": unique_ratio,
                "partial_unexpected_list": duplicates[column].head(20).tolist()
            }
        )
    
    def expect_table_row_count_to_be_between(
        self,
        df: pd.DataFrame,
        min_value: Optional[int] = None,
        max_value: Optional[int] = None
    ) -> GEValidationResult:
        """
        Expect row count to be within range.
        
        Args:
            df: DataFrame to validate
            min_value: Minimum row count
            max_value: Maximum row count
            
        Returns:
            GEValidationResult
        """
        row_count = len(df)
        
        success = True
        if min_value is not None and row_count < min_value:
            success = False
        if max_value is not None and row_count > max_value:
            success = False
        
        return GEValidationResult(
            expectation_type="expect_table_row_count_to_be_between",
            success=success,
            column=None,
            kwargs={"min_value": min_value, "max_value": max_value},
            result={
                "observed_value": row_count
            }
        )
    
    def expect_column_values_to_be_in_set(
        self,
        df: pd.DataFrame,
        column: str,
        value_set: List[Any],
        mostly: float = 1.0
    ) -> GEValidationResult:
        """
        Expect column values to be in a set of valid values.
        
        Args:
            df: DataFrame to validate
            column: Column name
            value_set: Set of valid values
            mostly: Proportion that must be in set (0-1)
            
        Returns:
            GEValidationResult
        """
        if column not in df.columns:
            return GEValidationResult(
                expectation_type="expect_column_values_to_be_in_set",
                success=False,
                column=column,
                kwargs={"value_set": value_set, "mostly": mostly},
                result={"error": f"Column '{column}' not found"}
            )
        
        non_null = df[column].dropna()
        total = len(non_null)
        
        if total == 0:
            return GEValidationResult(
                expectation_type="expect_column_values_to_be_in_set",
                success=True,
                column=column,
                kwargs={"value_set": value_set, "mostly": mostly},
                result={"observed_value": "No non-null values"}
            )
        
        in_set = non_null.isin(value_set)
        passing_count = in_set.sum()
        passing_ratio = passing_count / total
        success = passing_ratio >= mostly
        
        unexpected = non_null[~in_set].unique()
        
        return GEValidationResult(
            expectation_type="expect_column_values_to_be_in_set",
            success=success,
            column=column,
            kwargs={"value_set": value_set, "mostly": mostly},
            result={
                "element_count": total,
                "unexpected_count": total - passing_count,
                "unexpected_percent": (1 - passing_ratio) * 100,
                "partial_unexpected_list": unexpected[:20].tolist()
            }
        )
    
    def expect_column_value_lengths_to_be_between(
        self,
        df: pd.DataFrame,
        column: str,
        min_value: Optional[int] = None,
        max_value: Optional[int] = None,
        mostly: float = 1.0
    ) -> GEValidationResult:
        """
        Expect string column value lengths to be within range.
        
        Args:
            df: DataFrame to validate
            column: Column name
            min_value: Minimum string length
            max_value: Maximum string length
            mostly: Proportion that must pass (0-1)
            
        Returns:
            GEValidationResult
        """
        if column not in df.columns:
            return GEValidationResult(
                expectation_type="expect_column_value_lengths_to_be_between",
                success=False,
                column=column,
                kwargs={"min_value": min_value, "max_value": max_value, "mostly": mostly},
                result={"error": f"Column '{column}' not found"}
            )
        
        non_null = df[column].dropna().astype(str)
        total = len(non_null)
        
        if total == 0:
            return GEValidationResult(
                expectation_type="expect_column_value_lengths_to_be_between",
                success=True,
                column=column,
                kwargs={"min_value": min_value, "max_value": max_value, "mostly": mostly},
                result={"observed_value": "No non-null values"}
            )
        
        lengths = non_null.str.len()
        valid = lengths.copy()
        
        if min_value is not None:
            valid = valid[valid >= min_value]
        if max_value is not None:
            valid = valid[valid <= max_value]
        
        passing_count = len(valid)
        passing_ratio = passing_count / total
        success = passing_ratio >= mostly
        
        return GEValidationResult(
            expectation_type="expect_column_value_lengths_to_be_between",
            success=success,
            column=column,
            kwargs={"min_value": min_value, "max_value": max_value, "mostly": mostly},
            result={
                "element_count": total,
                "unexpected_count": total - passing_count,
                "unexpected_percent": (1 - passing_ratio) * 100
            }
        )
    
    def validate_iot_batch(
        self,
        df: pd.DataFrame,
        batch_id: str
    ) -> GEValidationSuite:
        """
        Run IoT data validation suite.
        
        Args:
            df: IoT DataFrame
            batch_id: Batch identifier
            
        Returns:
            GEValidationSuite
        """
        results = []
        
        # Row count check
        results.append(self.expect_table_row_count_to_be_between(
            df, min_value=validation_config.min_row_count
        ))
        
        # Non-null checks for required fields
        for col in ["device_id", "timestamp", "reading_id"]:
            if col in df.columns:
                results.append(self.expect_column_values_to_not_be_null(df, col))
        
        # Temperature range
        if "temperature" in df.columns:
            results.append(self.expect_column_values_to_be_between(
                df, "temperature",
                min_value=validation_config.temp_min,
                max_value=validation_config.temp_max,
                mostly=0.95  # Allow 5% anomalies
            ))
        
        # Humidity range
        if "humidity" in df.columns:
            results.append(self.expect_column_values_to_be_between(
                df, "humidity",
                min_value=validation_config.humidity_min,
                max_value=validation_config.humidity_max,
                mostly=0.95
            ))
        
        # Battery level range
        if "battery_level" in df.columns:
            results.append(self.expect_column_values_to_be_between(
                df, "battery_level",
                min_value=validation_config.battery_min,
                max_value=validation_config.battery_max,
                mostly=0.95
            ))
        
        # Uniqueness
        if "reading_id" in df.columns:
            results.append(self.expect_column_values_to_be_unique(df, "reading_id"))
        
        # Device ID format
        if "device_id" in df.columns:
            results.append(self.expect_column_value_lengths_to_be_between(
                df, "device_id", min_value=5, max_value=20
            ))
        
        # Status values
        if "status" in df.columns:
            results.append(self.expect_column_values_to_be_in_set(
                df, "status",
                value_set=["active", "idle", "maintenance", "error", "offline"],
                mostly=0.99
            ))
        
        # Calculate statistics
        success_count = sum(1 for r in results if r.success)
        total_checks = len(results)
        
        suite = GEValidationSuite(
            suite_name="iot_validation_suite",
            data_type="iot",
            batch_id=batch_id,
            run_time=datetime.utcnow().isoformat(),
            success=all(r.success for r in results),
            statistics={
                "evaluated_expectations": total_checks,
                "successful_expectations": success_count,
                "unsuccessful_expectations": total_checks - success_count,
                "success_percent": (success_count / total_checks * 100) if total_checks > 0 else 0
            },
            results=results
        )
        
        logger.info(
            f"IoT GE validation: {success_count}/{total_checks} passed "
            f"(success: {suite.success})"
        )
        
        return suite
    
    def validate_business_batch(
        self,
        df: pd.DataFrame,
        batch_id: str
    ) -> GEValidationSuite:
        """
        Run business data validation suite.
        
        Args:
            df: Business DataFrame
            batch_id: Batch identifier
            
        Returns:
            GEValidationSuite
        """
        results = []
        
        # Row count
        results.append(self.expect_table_row_count_to_be_between(
            df, min_value=validation_config.min_row_count
        ))
        
        # Non-null checks
        for col in ["order_id", "customer_id", "created_at"]:
            if col in df.columns:
                results.append(self.expect_column_values_to_not_be_null(df, col))
        
        # Order amount range
        if "order_amount" in df.columns:
            results.append(self.expect_column_values_to_be_between(
                df, "order_amount",
                min_value=validation_config.order_amount_min,
                max_value=validation_config.order_amount_max,
                mostly=0.97
            ))
        
        # Items count positive
        if "items_count" in df.columns:
            results.append(self.expect_column_values_to_be_between(
                df, "items_count",
                min_value=1,
                mostly=0.99
            ))
        
        # Uniqueness
        if "order_id" in df.columns:
            results.append(self.expect_column_values_to_be_unique(df, "order_id"))
        
        # Currency values
        if "currency" in df.columns:
            results.append(self.expect_column_values_to_be_in_set(
                df, "currency",
                value_set=["USD", "CAD", "GBP", "EUR", "AUD", "JPY", "BRL", "INR", "MXN"],
                mostly=0.99
            ))
        
        # Status values
        if "status" in df.columns:
            results.append(self.expect_column_values_to_be_in_set(
                df, "status",
                value_set=["pending", "confirmed", "processing", "shipped", 
                          "delivered", "cancelled", "refunded"],
                mostly=0.99
            ))
        
        # Payment method values
        if "payment_method" in df.columns:
            results.append(self.expect_column_values_to_be_in_set(
                df, "payment_method",
                value_set=["credit_card", "debit_card", "paypal", "bank_transfer", 
                          "crypto", "apple_pay", "google_pay"],
                mostly=0.99
            ))
        
        success_count = sum(1 for r in results if r.success)
        total_checks = len(results)
        
        suite = GEValidationSuite(
            suite_name="business_validation_suite",
            data_type="business",
            batch_id=batch_id,
            run_time=datetime.utcnow().isoformat(),
            success=all(r.success for r in results),
            statistics={
                "evaluated_expectations": total_checks,
                "successful_expectations": success_count,
                "unsuccessful_expectations": total_checks - success_count,
                "success_percent": (success_count / total_checks * 100) if total_checks > 0 else 0
            },
            results=results
        )
        
        logger.info(
            f"Business GE validation: {success_count}/{total_checks} passed "
            f"(success: {suite.success})"
        )
        
        return suite
    
    def save_validation_result(
        self,
        suite: GEValidationSuite,
        output_path: Optional[str] = None
    ) -> str:
        """
        Save validation results to JSON file.
        
        Args:
            suite: Validation suite results
            output_path: Custom output path
            
        Returns:
            Path to saved file
        """
        if output_path is None:
            output_path = self.output_dir / f"{suite.batch_id}_{suite.data_type}_validation.json"
        
        with open(output_path, "w") as f:
            json.dump(suite.to_dict(), f, indent=2, default=str)
        
        logger.info(f"Saved validation results to {output_path}")
        return str(output_path)


if __name__ == "__main__":
    # Example usage
    from dataflowx.io.iot_generator import IoTDataGenerator
    
    print("Testing Great Expectations Validator...")
    
    # Generate test data
    iot_gen = IoTDataGenerator(num_devices=100, anomaly_rate=0.05, seed=42)
    iot_df = iot_gen.generate_batch_dataframe(batch_size=1000)
    
    # Validate
    validator = GEValidator()
    suite = validator.validate_iot_batch(iot_df, batch_id="test_ge_001")
    
    print(f"\n=== GE Validation Suite ===")
    print(f"Suite: {suite.suite_name}")
    print(f"Success: {suite.success}")
    print(f"Statistics: {suite.statistics}")
    print(f"\nResults:")
    for result in suite.results:
        status = "✓" if result.success else "✗"
        print(f"  {status} {result.expectation_type} ({result.column})")
    
    # Save results
    output_path = validator.save_validation_result(suite)
    print(f"\nResults saved to: {output_path}")
