"""
Tests for monitoring modules (metrics and alerts).
"""

import pytest
import json
from pathlib import Path
from datetime import datetime

from dataflowx.monitoring.metrics_logger import (
    MetricsLogger, BatchMetrics, PipelineMetric, format_duration
)
from dataflowx.monitoring.alerts import (
    AlertManager, Alert, AlertType, AlertSeverity
)


class TestMetricsLogger:
    """Tests for metrics logger."""
    
    @pytest.fixture
    def metrics_logger(self, tmp_path):
        """Create metrics logger with temp output dir."""
        return MetricsLogger(
            output_dir=str(tmp_path / "metrics"),
            enable_db=False,
            enable_file=True,
            enable_console=False
        )
    
    def test_start_batch(self, metrics_logger):
        """Test starting a batch."""
        batch = metrics_logger.start_batch("batch_001", "run_123", "iot")
        
        assert batch.batch_id == "batch_001"
        assert batch.dag_run_id == "run_123"
        assert batch.data_type == "iot"
        assert batch.start_time is not None
    
    def test_end_batch(self, metrics_logger):
        """Test ending a batch."""
        metrics_logger.start_batch("batch_001", "run_123", "iot")
        metrics_logger.log_records_processed(1000, 950, 50)
        batch = metrics_logger.end_batch(success=True)
        
        assert batch.end_time is not None
        assert batch.processing_time_seconds >= 0
        assert batch.total_records == 1000
        assert batch.valid_records == 950
        assert batch.reliability_score == 0.95
    
    def test_log_records_processed(self, metrics_logger):
        """Test logging record counts."""
        metrics_logger.start_batch("batch_001", "run_123", "iot")
        metrics_logger.log_records_processed(total=5000, valid=4800, invalid=200)
        batch = metrics_logger.end_batch()
        
        assert batch.total_records == 5000
        assert batch.valid_records == 4800
        assert batch.invalid_records == 200
    
    def test_log_files_processed(self, metrics_logger):
        """Test logging file count."""
        metrics_logger.start_batch("batch_001", "run_123", "iot")
        metrics_logger.log_files_processed(10)
        batch = metrics_logger.end_batch()
        
        assert batch.files_processed == 10
    
    def test_log_validation_result(self, metrics_logger):
        """Test logging validation results."""
        metrics_logger.start_batch("batch_001", "run_123", "iot")
        metrics_logger.log_validation_result(passed=True, check_name="null_check")
        metrics_logger.log_validation_result(passed=False, check_name="range_check")
        batch = metrics_logger.end_batch()
        
        assert batch.validation_passed == False  # One check failed
    
    def test_log_error(self, metrics_logger):
        """Test logging errors."""
        metrics_logger.start_batch("batch_001", "run_123", "iot")
        metrics_logger.log_error("Test error message", error_type="validation")
        batch = metrics_logger.end_batch()
        
        assert len(batch.errors) == 1
        assert "Test error message" in batch.errors
    
    def test_get_summary(self, metrics_logger):
        """Test getting summary across batches."""
        # Process first batch
        metrics_logger.start_batch("batch_001", "run_123", "iot")
        metrics_logger.log_records_processed(1000, 900, 100)
        metrics_logger.end_batch()
        
        # Process second batch
        metrics_logger.start_batch("batch_002", "run_124", "iot")
        metrics_logger.log_records_processed(1000, 950, 50)
        metrics_logger.end_batch()
        
        summary = metrics_logger.get_summary()
        
        assert summary["batches_processed"] == 2
        assert summary["total_records"] == 2000
        assert summary["valid_records"] == 1850
        assert summary["overall_reliability"] == 0.925
    
    def test_file_output(self, metrics_logger, tmp_path):
        """Test that metrics are written to file."""
        metrics_logger.start_batch("batch_001", "run_123", "iot")
        metrics_logger.log_records_processed(1000, 950, 50)
        metrics_logger.end_batch()
        
        # Check file exists
        metrics_dir = tmp_path / "metrics"
        files = list(metrics_dir.glob("*.json"))
        assert len(files) == 1
        
        # Verify content
        with open(files[0]) as f:
            data = json.load(f)
        assert data["batch_id"] == "batch_001"
        assert data["total_records"] == 1000


class TestAlertManager:
    """Tests for alert manager."""
    
    @pytest.fixture
    def alert_manager(self, tmp_path):
        """Create alert manager with temp output dir."""
        return AlertManager(
            output_dir=str(tmp_path / "alerts"),
            reliability_threshold=0.90,
            enable_console=False,
            enable_file=True
        )
    
    def test_send_alert(self, alert_manager):
        """Test sending a basic alert."""
        alert = alert_manager.send_alert(
            alert_type=AlertType.VALIDATION_FAILURE,
            severity=AlertSeverity.WARNING,
            title="Test Alert",
            message="This is a test alert",
            batch_id="batch_001"
        )
        
        assert isinstance(alert, Alert)
        assert alert.alert_type == "validation_failure"
        assert alert.severity == "warning"
        assert alert.title == "Test Alert"
        assert alert.batch_id == "batch_001"
    
    def test_alert_id_generation(self, alert_manager):
        """Test that alert IDs are unique."""
        alert1 = alert_manager.send_alert(
            AlertType.VALIDATION_FAILURE, AlertSeverity.WARNING,
            "Alert 1", "Message 1"
        )
        alert2 = alert_manager.send_alert(
            AlertType.VALIDATION_FAILURE, AlertSeverity.WARNING,
            "Alert 2", "Message 2"
        )
        
        assert alert1.alert_id != alert2.alert_id
    
    def test_alert_validation_failure(self, alert_manager):
        """Test validation failure alert helper."""
        alert = alert_manager.alert_validation_failure(
            batch_id="batch_001",
            check_name="null_check",
            failed_count=100,
            total_count=1000
        )
        
        assert alert.alert_type == "validation_failure"
        assert "null_check" in alert.title
        assert alert.details["failure_rate"] == 0.1
    
    def test_alert_low_reliability(self, alert_manager):
        """Test low reliability alert."""
        alert = alert_manager.alert_low_reliability(
            batch_id="batch_001",
            reliability_score=0.75
        )
        
        assert alert.alert_type == "low_reliability"
        assert alert.severity == "critical"  # Below 0.8
    
    def test_check_and_alert_reliability(self, alert_manager):
        """Test automatic reliability check and alert."""
        # Should not alert (above threshold)
        alert = alert_manager.check_and_alert_reliability("batch_001", 0.95)
        assert alert is None
        
        # Should alert (below threshold)
        alert = alert_manager.check_and_alert_reliability("batch_002", 0.85)
        assert alert is not None
        assert alert.alert_type == "low_reliability"
    
    def test_alert_task_failure(self, alert_manager):
        """Test task failure alert."""
        alert = alert_manager.alert_task_failure(
            dag_run_id="run_123",
            task_id="transform_task",
            error_message="OutOfMemoryError",
            retry_count=2
        )
        
        assert alert.alert_type == "task_failure"
        assert "transform_task" in alert.title
    
    def test_get_alerts_filtered(self, alert_manager):
        """Test getting filtered alerts."""
        # Send various alerts
        alert_manager.send_alert(
            AlertType.VALIDATION_FAILURE, AlertSeverity.WARNING,
            "Warning 1", "Message"
        )
        alert_manager.send_alert(
            AlertType.ANOMALY_DETECTED, AlertSeverity.WARNING,
            "Warning 2", "Message"
        )
        alert_manager.send_alert(
            AlertType.TASK_FAILURE, AlertSeverity.ERROR,
            "Error 1", "Message"
        )
        
        # Filter by severity
        warnings = alert_manager.get_alerts(severity=AlertSeverity.WARNING)
        assert len(warnings) == 2
        
        # Filter by type
        validation = alert_manager.get_alerts(alert_type=AlertType.VALIDATION_FAILURE)
        assert len(validation) == 1
    
    def test_acknowledge_alert(self, alert_manager):
        """Test acknowledging alerts."""
        alert = alert_manager.send_alert(
            AlertType.VALIDATION_FAILURE, AlertSeverity.WARNING,
            "Test", "Message"
        )
        
        assert not alert.acknowledged
        
        success = alert_manager.acknowledge_alert(alert.alert_id)
        assert success
        assert alert.acknowledged
    
    def test_get_alert_summary(self, alert_manager):
        """Test alert summary."""
        alert_manager.send_alert(
            AlertType.VALIDATION_FAILURE, AlertSeverity.WARNING,
            "Warning", "Message"
        )
        alert_manager.send_alert(
            AlertType.TASK_FAILURE, AlertSeverity.ERROR,
            "Error", "Message"
        )
        
        summary = alert_manager.get_alert_summary()
        
        assert summary["total_alerts"] == 2
        assert summary["by_severity"]["warning"] == 1
        assert summary["by_severity"]["error"] == 1
    
    def test_file_output(self, alert_manager, tmp_path):
        """Test that alerts are written to file."""
        alert_manager.send_alert(
            AlertType.VALIDATION_FAILURE, AlertSeverity.WARNING,
            "Test Alert", "Test message",
            batch_id="batch_001"
        )
        
        alerts_dir = tmp_path / "alerts"
        files = list(alerts_dir.glob("*.json"))
        assert len(files) == 1


class TestFormatDuration:
    """Tests for duration formatting."""
    
    def test_seconds(self):
        assert format_duration(30) == "30.00s"
        assert format_duration(5.5) == "5.50s"
    
    def test_minutes(self):
        assert format_duration(90) == "1.5m"
        assert format_duration(300) == "5.0m"
    
    def test_hours(self):
        assert format_duration(3600) == "1.0h"
        assert format_duration(7200) == "2.0h"


if __name__ == "__main__":
    pytest.main([__file__, "-v"])
