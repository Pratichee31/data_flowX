"""
Alert Manager

Handles alerting for pipeline failures and anomalies.
Designed for extensibility - can plug in real notification services.
"""

import json
import logging
from datetime import datetime
from pathlib import Path
from typing import Callable, Dict, List, Optional, Any
from dataclasses import dataclass, field, asdict
from enum import Enum

logger = logging.getLogger(__name__)


class AlertSeverity(Enum):
    """Alert severity levels."""
    INFO = "info"
    WARNING = "warning"
    ERROR = "error"
    CRITICAL = "critical"


class AlertType(Enum):
    """Types of alerts."""
    VALIDATION_FAILURE = "validation_failure"
    PROCESSING_FAILURE = "processing_failure"
    ANOMALY_DETECTED = "anomaly_detected"
    LOW_RELIABILITY = "low_reliability"
    TASK_FAILURE = "task_failure"
    THRESHOLD_BREACH = "threshold_breach"


@dataclass
class Alert:
    """Represents a single alert."""
    alert_id: str
    alert_type: str
    severity: str
    title: str
    message: str
    timestamp: str = field(default_factory=lambda: datetime.utcnow().isoformat())
    batch_id: Optional[str] = None
    dag_run_id: Optional[str] = None
    details: Dict = field(default_factory=dict)
    acknowledged: bool = False
    
    def to_dict(self) -> Dict:
        return asdict(self)


class AlertManager:
    """
    Manages alerts for the data pipeline.
    
    Alert channels (extensible):
    - Log file (default)
    - Console output
    - Webhook (for Slack/Teams integration)
    - Email (can be extended)
    
    Example usage:
        alerts = AlertManager()
        
        # Register custom alert handler
        alerts.register_handler("slack", my_slack_handler)
        
        # Send alert
        alerts.send_alert(
            AlertType.VALIDATION_FAILURE,
            AlertSeverity.ERROR,
            "Validation failed for batch",
            "Temperature values out of range",
            batch_id="batch_001"
        )
    """
    
    def __init__(
        self,
        output_dir: Optional[str] = None,
        reliability_threshold: float = 0.90,
        enable_console: bool = True,
        enable_file: bool = True
    ):
        """
        Initialize alert manager.
        
        Args:
            output_dir: Directory for alert files
            reliability_threshold: Threshold for low reliability alerts
            enable_console: Print alerts to console
            enable_file: Write alerts to file
        """
        self.output_dir = Path(output_dir) if output_dir else Path("/tmp/dataflowx_alerts")
        self.output_dir.mkdir(parents=True, exist_ok=True)
        
        self.reliability_threshold = reliability_threshold
        self.enable_console = enable_console
        self.enable_file = enable_file
        
        # Alert handlers
        self._handlers: Dict[str, Callable] = {}
        
        # Alert history
        self._alerts: List[Alert] = []
        
        # Alert counter for ID generation
        self._alert_counter = 0
        
        logger.info(f"AlertManager initialized with output dir: {self.output_dir}")
    
    def register_handler(
        self,
        name: str,
        handler: Callable[[Alert], bool]
    ):
        """
        Register a custom alert handler.
        
        Args:
            name: Handler name
            handler: Callable that takes Alert and returns success bool
            
        Example:
            def slack_handler(alert: Alert) -> bool:
                # Send to Slack webhook
                return True
            alerts.register_handler("slack", slack_handler)
        """
        self._handlers[name] = handler
        logger.info(f"Registered alert handler: {name}")
    
    def unregister_handler(self, name: str):
        """Remove an alert handler."""
        if name in self._handlers:
            del self._handlers[name]
    
    def _generate_alert_id(self) -> str:
        """Generate unique alert ID."""
        self._alert_counter += 1
        timestamp = datetime.utcnow().strftime("%Y%m%d%H%M%S")
        return f"ALERT-{timestamp}-{self._alert_counter:04d}"
    
    def send_alert(
        self,
        alert_type: AlertType,
        severity: AlertSeverity,
        title: str,
        message: str,
        batch_id: Optional[str] = None,
        dag_run_id: Optional[str] = None,
        details: Optional[Dict] = None
    ) -> Alert:
        """
        Send an alert through all configured channels.
        
        Args:
            alert_type: Type of alert
            severity: Alert severity
            title: Alert title
            message: Alert message
            batch_id: Related batch ID
            dag_run_id: Related DAG run ID
            details: Additional details
            
        Returns:
            Created Alert object
        """
        alert = Alert(
            alert_id=self._generate_alert_id(),
            alert_type=alert_type.value,
            severity=severity.value,
            title=title,
            message=message,
            batch_id=batch_id,
            dag_run_id=dag_run_id,
            details=details or {}
        )
        
        self._alerts.append(alert)
        
        # Console output
        if self.enable_console:
            self._log_alert(alert)
        
        # File output
        if self.enable_file:
            self._write_alert_to_file(alert)
        
        # Custom handlers
        for handler_name, handler in self._handlers.items():
            try:
                handler(alert)
                logger.debug(f"Alert sent via {handler_name}")
            except Exception as e:
                logger.error(f"Alert handler {handler_name} failed: {e}")
        
        return alert
    
    def _log_alert(self, alert: Alert):
        """Log alert to console/logger."""
        severity_icon = {
            "info": "ℹ️",
            "warning": "⚠️",
            "error": "❌",
            "critical": "🚨"
        }.get(alert.severity, "📢")
        
        log_msg = (
            f"\n{severity_icon} ALERT [{alert.severity.upper()}] {severity_icon}\n"
            f"  ID: {alert.alert_id}\n"
            f"  Type: {alert.alert_type}\n"
            f"  Title: {alert.title}\n"
            f"  Message: {alert.message}\n"
            f"  Batch: {alert.batch_id or 'N/A'}\n"
            f"  Time: {alert.timestamp}"
        )
        
        if alert.severity == "critical":
            logger.critical(log_msg)
        elif alert.severity == "error":
            logger.error(log_msg)
        elif alert.severity == "warning":
            logger.warning(log_msg)
        else:
            logger.info(log_msg)
    
    def _write_alert_to_file(self, alert: Alert):
        """Write alert to JSON file."""
        filename = f"{alert.alert_id}.json"
        filepath = self.output_dir / filename
        
        with open(filepath, "w") as f:
            json.dump(alert.to_dict(), f, indent=2)
    
    def alert_validation_failure(
        self,
        batch_id: str,
        check_name: str,
        failed_count: int,
        total_count: int,
        details: Optional[Dict] = None
    ) -> Alert:
        """Send validation failure alert."""
        failure_rate = failed_count / total_count if total_count > 0 else 0
        severity = AlertSeverity.ERROR if failure_rate > 0.1 else AlertSeverity.WARNING
        
        return self.send_alert(
            alert_type=AlertType.VALIDATION_FAILURE,
            severity=severity,
            title=f"Validation Failed: {check_name}",
            message=f"{failed_count}/{total_count} records failed validation ({failure_rate:.1%})",
            batch_id=batch_id,
            details={
                "check_name": check_name,
                "failed_count": failed_count,
                "total_count": total_count,
                "failure_rate": failure_rate,
                **(details or {})
            }
        )
    
    def alert_low_reliability(
        self,
        batch_id: str,
        reliability_score: float,
        threshold: Optional[float] = None
    ) -> Alert:
        """Send low reliability alert."""
        threshold = threshold or self.reliability_threshold
        
        severity = AlertSeverity.CRITICAL if reliability_score < 0.8 else AlertSeverity.ERROR
        
        return self.send_alert(
            alert_type=AlertType.LOW_RELIABILITY,
            severity=severity,
            title="Low Data Reliability Detected",
            message=f"Reliability score {reliability_score:.1%} is below threshold {threshold:.1%}",
            batch_id=batch_id,
            details={
                "reliability_score": reliability_score,
                "threshold": threshold
            }
        )
    
    def alert_anomaly_detected(
        self,
        batch_id: str,
        anomaly_type: str,
        column: str,
        count: int,
        samples: Optional[List] = None
    ) -> Alert:
        """Send anomaly detection alert."""
        return self.send_alert(
            alert_type=AlertType.ANOMALY_DETECTED,
            severity=AlertSeverity.WARNING,
            title=f"Anomaly Detected in {column}",
            message=f"Found {count} anomalous values ({anomaly_type})",
            batch_id=batch_id,
            details={
                "anomaly_type": anomaly_type,
                "column": column,
                "count": count,
                "samples": samples[:5] if samples else []
            }
        )
    
    def alert_task_failure(
        self,
        dag_run_id: str,
        task_id: str,
        error_message: str,
        retry_count: int = 0
    ) -> Alert:
        """Send task failure alert."""
        severity = AlertSeverity.CRITICAL if retry_count >= 3 else AlertSeverity.ERROR
        
        return self.send_alert(
            alert_type=AlertType.TASK_FAILURE,
            severity=severity,
            title=f"Task Failed: {task_id}",
            message=error_message,
            dag_run_id=dag_run_id,
            details={
                "task_id": task_id,
                "retry_count": retry_count
            }
        )
    
    def check_and_alert_reliability(
        self,
        batch_id: str,
        reliability_score: float
    ) -> Optional[Alert]:
        """
        Check reliability and send alert if below threshold.
        
        Args:
            batch_id: Batch identifier
            reliability_score: Calculated reliability score
            
        Returns:
            Alert if sent, None otherwise
        """
        if reliability_score < self.reliability_threshold:
            return self.alert_low_reliability(batch_id, reliability_score)
        return None
    
    def get_alerts(
        self,
        severity: Optional[AlertSeverity] = None,
        alert_type: Optional[AlertType] = None,
        unacknowledged_only: bool = False
    ) -> List[Alert]:
        """
        Get filtered list of alerts.
        
        Args:
            severity: Filter by severity
            alert_type: Filter by type
            unacknowledged_only: Only return unacknowledged alerts
            
        Returns:
            Filtered list of alerts
        """
        alerts = self._alerts
        
        if severity:
            alerts = [a for a in alerts if a.severity == severity.value]
        
        if alert_type:
            alerts = [a for a in alerts if a.alert_type == alert_type.value]
        
        if unacknowledged_only:
            alerts = [a for a in alerts if not a.acknowledged]
        
        return alerts
    
    def acknowledge_alert(self, alert_id: str) -> bool:
        """
        Acknowledge an alert.
        
        Args:
            alert_id: Alert ID to acknowledge
            
        Returns:
            True if alert was found and acknowledged
        """
        for alert in self._alerts:
            if alert.alert_id == alert_id:
                alert.acknowledged = True
                return True
        return False
    
    def get_alert_summary(self) -> Dict:
        """Get summary of all alerts."""
        if not self._alerts:
            return {"total_alerts": 0}
        
        by_severity = {}
        by_type = {}
        
        for alert in self._alerts:
            by_severity[alert.severity] = by_severity.get(alert.severity, 0) + 1
            by_type[alert.alert_type] = by_type.get(alert.alert_type, 0) + 1
        
        return {
            "total_alerts": len(self._alerts),
            "unacknowledged": sum(1 for a in self._alerts if not a.acknowledged),
            "by_severity": by_severity,
            "by_type": by_type,
            "latest_alert": self._alerts[-1].to_dict() if self._alerts else None
        }


def create_slack_handler_mock(webhook_url: str) -> Callable[[Alert], bool]:
    """
    Create a mock Slack webhook handler for demonstration.
    
    This is a mock implementation that logs alerts instead of sending them.
    For production use, replace with actual Slack API integration using
    the requests library:
    
        import requests
        payload = {"text": f"*{alert.title}*\\n{alert.message}"}
        response = requests.post(webhook_url, json=payload)
        return response.status_code == 200
    
    Args:
        webhook_url: Slack webhook URL (logged but not used in mock)
        
    Returns:
        Handler function that logs alerts
    """
    def handler(alert: Alert) -> bool:
        logger.info(f"[SLACK MOCK] Would send to {webhook_url}: {alert.title}")
        return True
    
    return handler


def create_email_handler_mock(
    smtp_host: str,
    smtp_port: int,
    from_addr: str,
    to_addrs: List[str]
) -> Callable[[Alert], bool]:
    """
    Create a mock email handler for demonstration.
    
    This is a mock implementation that logs alerts instead of sending emails.
    For production use, replace with actual SMTP integration using smtplib.
    
    Args:
        smtp_host: SMTP server hostname (logged but not used in mock)
        smtp_port: SMTP server port (logged but not used in mock)
        from_addr: Sender email address (logged but not used in mock)
        to_addrs: List of recipient email addresses
        
    Returns:
        Handler function that logs alerts
    """
    def handler(alert: Alert) -> bool:
        logger.info(f"[EMAIL MOCK] Would send to {to_addrs}: {alert.title}")
        return True
    
    return handler


if __name__ == "__main__":
    # Example usage
    print("Testing AlertManager...")
    
    alerts = AlertManager()
    
    # Send various alerts
    alerts.send_alert(
        AlertType.VALIDATION_FAILURE,
        AlertSeverity.WARNING,
        "Schema Validation Failed",
        "Missing required column 'device_id'",
        batch_id="batch_001"
    )
    
    alerts.alert_low_reliability("batch_002", 0.85)
    
    alerts.alert_anomaly_detected(
        "batch_003",
        "zscore_outlier",
        "temperature",
        count=50,
        samples=[100.5, -55.2, 95.8]
    )
    
    alerts.alert_task_failure(
        "dag_run_456",
        "transform_task",
        "PySpark job failed: OutOfMemoryError",
        retry_count=2
    )
    
    # Get summary
    print(f"\nAlert Summary: {json.dumps(alerts.get_alert_summary(), indent=2)}")
