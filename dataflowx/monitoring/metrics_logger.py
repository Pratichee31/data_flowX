"""
Metrics Logger

Handles logging of pipeline metrics including processing times,
record counts, validation results, and reliability scores.
"""

import json
import logging
from datetime import datetime
from pathlib import Path
from typing import Dict, List, Optional, Any
from dataclasses import dataclass, field, asdict
import os

from dataflowx.config import db_config

logger = logging.getLogger(__name__)


@dataclass
class PipelineMetric:
    """Represents a single pipeline metric."""
    metric_name: str
    value: float
    unit: str
    timestamp: str = field(default_factory=lambda: datetime.utcnow().isoformat())
    tags: Dict[str, str] = field(default_factory=dict)
    
    def to_dict(self) -> Dict:
        return asdict(self)


@dataclass
class BatchMetrics:
    """Complete metrics for a batch processing run."""
    batch_id: str
    dag_run_id: str
    data_type: str
    start_time: str
    end_time: Optional[str] = None
    total_records: int = 0
    valid_records: int = 0
    invalid_records: int = 0
    files_processed: int = 0
    processing_time_seconds: float = 0.0
    validation_passed: bool = True
    reliability_score: float = 0.0
    errors: List[str] = field(default_factory=list)
    metrics: List[PipelineMetric] = field(default_factory=list)
    
    def to_dict(self) -> Dict:
        return {
            **asdict(self),
            "metrics": [m.to_dict() for m in self.metrics]
        }
    
    def calculate_reliability(self):
        """Calculate reliability score based on valid/total records."""
        if self.total_records > 0:
            self.reliability_score = self.valid_records / self.total_records
        else:
            self.reliability_score = 0.0


class MetricsLogger:
    """
    Logs pipeline metrics to various destinations.
    
    Supports logging to:
    - Console/File (via Python logging)
    - JSON files
    - PostgreSQL database
    
    Metrics tracked:
    - Records processed (total, valid, invalid)
    - Processing times
    - Reliability scores
    - Validation results
    - Error counts
    
    Example usage:
        logger = MetricsLogger(output_dir="/var/log/dataflowx")
        logger.start_batch("batch_001", "dag_run_123", "iot")
        logger.log_records_processed(1000, 950, 50)
        logger.end_batch()
        
        # Get summary
        summary = logger.get_summary()
    """
    
    def __init__(
        self,
        output_dir: Optional[str] = None,
        db_client=None,
        enable_console: bool = True,
        enable_file: bool = True,
        enable_db: bool = False
    ):
        """
        Initialize metrics logger.
        
        Args:
            output_dir: Directory for metrics files
            db_client: Database client for DB logging
            enable_console: Log to console
            enable_file: Log to file
            enable_db: Log to database
        """
        self.output_dir = Path(output_dir) if output_dir else Path("/tmp/dataflowx_metrics")
        self.output_dir.mkdir(parents=True, exist_ok=True)
        
        self.db_client = db_client
        self.enable_console = enable_console
        self.enable_file = enable_file
        self.enable_db = enable_db
        
        # Current batch being processed
        self._current_batch: Optional[BatchMetrics] = None
        
        # Historical metrics
        self._batch_history: List[BatchMetrics] = []
        
        logger.info(f"MetricsLogger initialized with output dir: {self.output_dir}")
    
    def start_batch(
        self,
        batch_id: str,
        dag_run_id: str,
        data_type: str
    ) -> BatchMetrics:
        """
        Start tracking a new batch.
        
        Args:
            batch_id: Unique batch identifier
            dag_run_id: Airflow DAG run ID
            data_type: Type of data being processed
            
        Returns:
            BatchMetrics object
        """
        self._current_batch = BatchMetrics(
            batch_id=batch_id,
            dag_run_id=dag_run_id,
            data_type=data_type,
            start_time=datetime.utcnow().isoformat()
        )
        
        self._log_metric(PipelineMetric(
            metric_name="batch_started",
            value=1,
            unit="count",
            tags={"batch_id": batch_id, "data_type": data_type}
        ))
        
        return self._current_batch
    
    def end_batch(self, success: bool = True) -> BatchMetrics:
        """
        End tracking current batch.
        
        Args:
            success: Whether batch completed successfully
            
        Returns:
            Completed BatchMetrics
        """
        if self._current_batch is None:
            logger.warning("No batch in progress to end")
            return BatchMetrics(batch_id="unknown", dag_run_id="unknown", data_type="unknown", start_time="")
        
        self._current_batch.end_time = datetime.utcnow().isoformat()
        
        # Calculate processing time
        start = datetime.fromisoformat(self._current_batch.start_time)
        end = datetime.fromisoformat(self._current_batch.end_time)
        self._current_batch.processing_time_seconds = (end - start).total_seconds()
        
        # Calculate reliability
        self._current_batch.calculate_reliability()
        
        # Log completion metric
        self._log_metric(PipelineMetric(
            metric_name="batch_completed",
            value=1 if success else 0,
            unit="count",
            tags={
                "batch_id": self._current_batch.batch_id,
                "data_type": self._current_batch.data_type,
                "success": str(success)
            }
        ))
        
        # Save batch metrics
        self._save_batch_metrics(self._current_batch)
        self._batch_history.append(self._current_batch)
        
        batch = self._current_batch
        self._current_batch = None
        
        return batch
    
    def log_records_processed(
        self,
        total: int,
        valid: int,
        invalid: int
    ):
        """Log record counts for current batch."""
        if self._current_batch:
            self._current_batch.total_records = total
            self._current_batch.valid_records = valid
            self._current_batch.invalid_records = invalid
        
        self._log_metric(PipelineMetric(
            metric_name="records_processed",
            value=total,
            unit="records",
            tags={"status": "total"}
        ))
        self._log_metric(PipelineMetric(
            metric_name="records_valid",
            value=valid,
            unit="records"
        ))
        self._log_metric(PipelineMetric(
            metric_name="records_invalid",
            value=invalid,
            unit="records"
        ))
    
    def log_files_processed(self, count: int):
        """Log number of files processed."""
        if self._current_batch:
            self._current_batch.files_processed = count
        
        self._log_metric(PipelineMetric(
            metric_name="files_processed",
            value=count,
            unit="files"
        ))
    
    def log_validation_result(
        self,
        passed: bool,
        check_name: str,
        details: Optional[Dict] = None
    ):
        """Log a validation result."""
        if self._current_batch and not passed:
            self._current_batch.validation_passed = False
        
        self._log_metric(PipelineMetric(
            metric_name="validation_check",
            value=1 if passed else 0,
            unit="pass/fail",
            tags={
                "check_name": check_name,
                "passed": str(passed),
                **(details or {})
            }
        ))
    
    def log_reliability_score(self, score: float):
        """Log reliability score."""
        if self._current_batch:
            self._current_batch.reliability_score = score
        
        self._log_metric(PipelineMetric(
            metric_name="reliability_score",
            value=score,
            unit="ratio"
        ))
    
    def log_error(self, error_message: str, error_type: str = "general"):
        """Log an error."""
        if self._current_batch:
            self._current_batch.errors.append(error_message)
        
        self._log_metric(PipelineMetric(
            metric_name="error",
            value=1,
            unit="count",
            tags={"type": error_type, "message": error_message[:100]}
        ))
        
        logger.error(f"Pipeline error ({error_type}): {error_message}")
    
    def log_processing_time(
        self,
        stage: str,
        duration_seconds: float
    ):
        """Log processing time for a stage."""
        self._log_metric(PipelineMetric(
            metric_name="processing_time",
            value=duration_seconds,
            unit="seconds",
            tags={"stage": stage}
        ))
    
    def _log_metric(self, metric: PipelineMetric):
        """Internal method to log a metric to all enabled destinations."""
        if self._current_batch:
            self._current_batch.metrics.append(metric)
        
        if self.enable_console:
            logger.info(
                f"METRIC: {metric.metric_name}={metric.value} {metric.unit} "
                f"tags={metric.tags}"
            )
    
    def _save_batch_metrics(self, batch: BatchMetrics):
        """Save batch metrics to file and optionally database."""
        if self.enable_file:
            filename = f"{batch.batch_id}_{batch.data_type}_{datetime.utcnow().strftime('%Y%m%d_%H%M%S')}.json"
            filepath = self.output_dir / filename
            
            with open(filepath, "w") as f:
                json.dump(batch.to_dict(), f, indent=2, default=str)
            
            logger.info(f"Saved batch metrics to {filepath}")
        
        if self.enable_db and self.db_client:
            try:
                self.db_client.insert_metric(
                    dag_run_id=batch.dag_run_id,
                    batch_id=batch.batch_id,
                    data_type=batch.data_type,
                    total_records=batch.total_records,
                    valid_records=batch.valid_records,
                    invalid_records=batch.invalid_records,
                    processing_time_seconds=batch.processing_time_seconds,
                    source_file="batch",
                    validation_details={"passed": batch.validation_passed}
                )
            except Exception as e:
                logger.error(f"Failed to save metrics to database: {e}")
    
    def get_summary(self) -> Dict:
        """
        Get summary of all logged metrics.
        
        Returns:
            Summary dictionary with aggregated metrics
        """
        if not self._batch_history:
            return {"message": "No batches processed yet"}
        
        total_records = sum(b.total_records for b in self._batch_history)
        valid_records = sum(b.valid_records for b in self._batch_history)
        invalid_records = sum(b.invalid_records for b in self._batch_history)
        
        avg_reliability = sum(b.reliability_score for b in self._batch_history) / len(self._batch_history)
        total_processing_time = sum(b.processing_time_seconds for b in self._batch_history)
        
        return {
            "batches_processed": len(self._batch_history),
            "total_records": total_records,
            "valid_records": valid_records,
            "invalid_records": invalid_records,
            "overall_reliability": valid_records / total_records if total_records > 0 else 0,
            "average_reliability": avg_reliability,
            "total_processing_time_seconds": total_processing_time,
            "average_processing_time_seconds": total_processing_time / len(self._batch_history),
            "errors_count": sum(len(b.errors) for b in self._batch_history)
        }
    
    def get_reliability_trend(self) -> List[Dict]:
        """
        Get reliability scores over time.
        
        Returns:
            List of reliability scores with timestamps
        """
        return [
            {
                "batch_id": b.batch_id,
                "timestamp": b.end_time or b.start_time,
                "reliability_score": b.reliability_score,
                "data_type": b.data_type
            }
            for b in self._batch_history
        ]


def format_duration(seconds: float) -> str:
    """Format duration in human-readable format."""
    if seconds < 60:
        return f"{seconds:.2f}s"
    elif seconds < 3600:
        minutes = seconds / 60
        return f"{minutes:.1f}m"
    else:
        hours = seconds / 3600
        return f"{hours:.1f}h"


if __name__ == "__main__":
    # Example usage
    print("Testing MetricsLogger...")
    
    metrics = MetricsLogger(enable_db=False)
    
    # Simulate batch processing
    metrics.start_batch("batch_001", "dag_run_123", "iot")
    metrics.log_files_processed(5)
    metrics.log_records_processed(total=10000, valid=9500, invalid=500)
    metrics.log_reliability_score(0.95)
    metrics.log_processing_time("extract", 5.2)
    metrics.log_processing_time("transform", 12.8)
    metrics.log_processing_time("load", 3.1)
    batch = metrics.end_batch(success=True)
    
    print(f"\nBatch completed:")
    print(f"  Records: {batch.total_records} total, {batch.valid_records} valid")
    print(f"  Reliability: {batch.reliability_score:.2%}")
    print(f"  Processing time: {format_duration(batch.processing_time_seconds)}")
    
    # Summary
    print(f"\nSummary: {metrics.get_summary()}")
