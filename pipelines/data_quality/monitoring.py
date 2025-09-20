"""
Monitoring and alerting logic for the data quality pipeline.

This module contains pipeline health monitoring and alert management
functionality for the data quality governance system.
"""

import logging
import requests
from datetime import datetime, timedelta
from typing import Dict, Any, List, Iterator, Optional

import apache_beam as beam
from apache_beam import DoFn, ParDo, Map

try:
    from google.cloud import monitoring_v3
    from google.cloud import logging_v2
except ImportError:
    monitoring_v3 = None
    logging_v2 = None


logger = logging.getLogger(__name__)


class PipelineHealthMonitor(DoFn):
    """Monitor the health of data pipelines."""

    def __init__(self, pipeline_name: str, project_id: str):
        """
        Initialize pipeline health monitor.

        Args:
            pipeline_name: Name of the pipeline to monitor
            project_id: Google Cloud project ID
        """
        self.pipeline_name = pipeline_name
        self.project_id = project_id
        self.monitoring_client = None
        self.logging_client = None

    def setup(self):
        """Set up monitoring and logging clients."""
        if monitoring_v3:
            self.monitoring_client = monitoring_v3.MetricServiceClient()
        else:
            logger.warning("Google Cloud Monitoring client not available")

        if logging_v2:
            self.logging_client = logging_v2.LoggingServiceV3Client()
        else:
            logger.warning("Google Cloud Logging client not available")

    def process(self, element: str, **kwargs) -> Iterator[Dict[str, Any]]:
        """
        Monitor pipeline health metrics.

        Args:
            element: Pipeline identifier (not used in monitoring)

        Yields:
            Pipeline health metrics
        """
        try:
            health_metrics = {
                'pipeline_name': self.pipeline_name,
                'timestamp': datetime.utcnow().isoformat(),
                'healthy_pipelines': 0,
                'pipeline_count': 1,
                'alerts': []
            }

            # Check Dataflow job status
            dataflow_status = self._check_dataflow_status()
            if dataflow_status['healthy']:
                health_metrics['healthy_pipelines'] += 1
            else:
                health_metrics['alerts'].append({
                    'type': 'pipeline_down',
                    'message': f"{self.pipeline_name} pipeline is not healthy",
                    'severity': 'high'
                })

            # Check error rates
            error_rate = self._check_error_rate()
            health_metrics['error_rate'] = error_rate

            if error_rate > 0.05:  # 5% error rate
                health_metrics['alerts'].append({
                    'type': 'high_error_rate',
                    'message': f"High error rate in {self.pipeline_name}: {error_rate".2%"}",
                    'severity': 'medium'
                })

            # Check processing latency
            latency = self._check_processing_latency()
            health_metrics['processing_latency'] = latency

            if latency > 60:  # 60 seconds
                health_metrics['alerts'].append({
                    'type': 'high_latency',
                    'message': f"High processing latency in {self.pipeline_name}: {latency} seconds",
                    'severity': 'medium'
                })

            # Check throughput
            throughput = self._check_throughput()
            health_metrics['throughput'] = throughput

            if throughput < 10:  # Less than 10 records per minute
                health_metrics['alerts'].append({
                    'type': 'low_throughput',
                    'message': f"Low throughput in {self.pipeline_name}: {throughput} records/min",
                    'severity': 'low'
                })

            yield health_metrics

        except Exception as e:
            logger.error(f"Error monitoring {self.pipeline_name} pipeline: {str(e)}")
            yield {
                'pipeline_name': self.pipeline_name,
                'timestamp': datetime.utcnow().isoformat(),
                'healthy_pipelines': 0,
                'pipeline_count': 1,
                'alerts': [{
                    'type': 'monitoring_error',
                    'message': f"Error monitoring pipeline: {str(e)}",
                    'severity': 'medium'
                }]
            }

    def _check_dataflow_status(self) -> Dict[str, Any]:
        """Check Dataflow job status."""
        try:
            if not self.monitoring_client:
                return {'healthy': True}  # Assume healthy if monitoring unavailable

            # Query for Dataflow job status
            project_name = f"projects/{self.project_id}"
            filter_str = f'resource.type = "dataflow_job" AND resource.labels.job_name = "*{self.pipeline_name}*"'

            # This is a simplified version - real implementation would query actual metrics
            return {'healthy': True}

        except Exception as e:
            logger.error(f"Error checking Dataflow status: {str(e)}")
            return {'healthy': False, 'error': str(e)}

    def _check_error_rate(self) -> float:
        """Check pipeline error rate."""
        try:
            # Query for error metrics
            # This is a simplified version - real implementation would query actual metrics
            return 0.02  # 2% error rate as example

        except Exception as e:
            logger.error(f"Error checking error rate: {str(e)}")
            return 0.0

    def _check_processing_latency(self) -> float:
        """Check processing latency."""
        try:
            # Query for latency metrics
            # This is a simplified version - real implementation would query actual metrics
            return 25.0  # 25 seconds as example

        except Exception as e:
            logger.error(f"Error checking processing latency: {str(e)}")
            return 0.0

    def _check_throughput(self) -> float:
        """Check pipeline throughput."""
        try:
            # Query for throughput metrics
            # This is a simplified version - real implementation would query actual metrics
            return 150.0  # 150 records per minute as example

        except Exception as e:
            logger.error(f"Error checking throughput: {str(e)}")
            return 0.0


class AlertManager(DoFn):
    """Manage alerts based on monitoring data."""

    def __init__(self, webhook_url: Optional[str], quality_threshold: float):
        """
        Initialize alert manager.

        Args:
            webhook_url: Webhook URL for sending alerts
            quality_threshold: Quality score threshold for alerts
        """
        self.webhook_url = webhook_url
        self.quality_threshold = quality_threshold

    def process(self, element: Dict[str, Any], **kwargs) -> Iterator[Dict[str, Any]]:
        """
        Process monitoring data and generate alerts.

        Args:
            element: Monitoring data to analyze

        Yields:
            Alert notifications
        """
        try:
            alerts = []

            # Check pipeline health
            health_rate = element.get('pipeline_health_rate', 1.0)
            if health_rate < 0.8:
                alerts.append({
                    'alert_type': 'pipeline_health',
                    'severity': 'high' if health_rate < 0.5 else 'medium',
                    'message': f"Pipeline health rate is {health_rate".2%"}",
                    'timestamp': element.get('timestamp'),
                    'channels': ['email', 'slack', 'pagerduty'] if health_rate < 0.5 else ['email', 'slack']
                })

            # Check quality score
            quality_score = element.get('average_quality_score', 1.0)
            if quality_score < self.quality_threshold:
                alerts.append({
                    'alert_type': 'data_quality',
                    'severity': 'high' if quality_score < 0.6 else 'medium',
                    'message': f"Data quality score is {quality_score".2%"}, below threshold {self.quality_threshold".2%"}",
                    'timestamp': element.get('timestamp'),
                    'channels': ['email', 'slack']
                })

            # Check system status
            system_status = element.get('system_status', 'HEALTHY')
            if system_status == 'CRITICAL':
                alerts.append({
                    'alert_type': 'system_status',
                    'severity': 'critical',
                    'message': "System status is CRITICAL",
                    'timestamp': element.get('timestamp'),
                    'channels': ['pagerduty', 'slack', 'email']
                })

            # Process individual alerts from monitoring
            for alert in element.get('alerts', []):
                alerts.append({
                    'alert_type': alert.get('type', 'unknown'),
                    'severity': alert.get('severity', 'medium'),
                    'message': alert.get('message', 'Unknown alert'),
                    'timestamp': element.get('timestamp'),
                    'channels': self._get_channels_for_severity(alert.get('severity', 'medium'))
                })

            # Send alerts if webhook is configured
            if self.webhook_url and alerts:
                self._send_webhook_alerts(alerts)

            # Yield alert summary
            yield {
                'timestamp': element.get('timestamp'),
                'alert_count': len(alerts),
                'critical_alerts': len([a for a in alerts if a['severity'] == 'critical']),
                'high_alerts': len([a for a in alerts if a['severity'] == 'high']),
                'medium_alerts': len([a for a in alerts if a['severity'] == 'medium']),
                'low_alerts': len([a for a in alerts if a['severity'] == 'low']),
                'alerts': alerts
            }

        except Exception as e:
            logger.error(f"Error in alert management: {str(e)}")
            yield {
                'timestamp': datetime.utcnow().isoformat(),
                'alert_count': 1,
                'critical_alerts': 0,
                'high_alerts': 0,
                'medium_alerts': 1,
                'low_alerts': 0,
                'alerts': [{
                    'alert_type': 'alert_manager_error',
                    'severity': 'medium',
                    'message': f"Error in alert manager: {str(e)}",
                    'timestamp': datetime.utcnow().isoformat(),
                    'channels': ['email']
                }]
            }

    def _get_channels_for_severity(self, severity: str) -> List[str]:
        """Get notification channels for alert severity."""
        channels_map = {
            'critical': ['pagerduty', 'slack', 'email'],
            'high': ['slack', 'email'],
            'medium': ['slack'],
            'low': ['email']
        }
        return channels_map.get(severity, ['email'])

    def _send_webhook_alerts(self, alerts: List[Dict[str, Any]]):
        """Send alerts to webhook endpoint."""
        try:
            if not self.webhook_url:
                return

            payload = {
                'timestamp': datetime.utcnow().isoformat(),
                'alerts': alerts,
                'source': 'cemai-data-pipelines'
            }

            response = requests.post(
                self.webhook_url,
                json=payload,
                headers={'Content-Type': 'application/json'},
                timeout=10
            )

            if response.status_code == 200:
                logger.info(f"Successfully sent {len(alerts)} alerts to webhook")
            else:
                logger.error(f"Failed to send alerts to webhook: {response.status_code}")

        except Exception as e:
            logger.error(f"Error sending webhook alerts: {str(e)}")


class SystemStatusChecker(DoFn):
    """Check overall system status and health."""

    def process(self, element: Dict[str, Any], **kwargs) -> Iterator[Dict[str, Any]]:
        """
        Check and report overall system status.

        Args:
            element: System health data

        Yields:
            System status report
        """
        try:
            # Determine overall system status
            pipeline_health = element.get('pipeline_health_rate', 1.0)
            quality_score = element.get('average_quality_score', 1.0)
            alert_count = element.get('alert_count', 0)

            # Calculate overall status
            if pipeline_health < 0.5 or quality_score < 0.5 or alert_count > 10:
                overall_status = 'CRITICAL'
            elif pipeline_health < 0.8 or quality_score < 0.7 or alert_count > 5:
                overall_status = 'WARNING'
            else:
                overall_status = 'HEALTHY'

            system_status = {
                'timestamp': datetime.utcnow().isoformat(),
                'overall_status': overall_status,
                'pipeline_health_rate': pipeline_health,
                'average_quality_score': quality_score,
                'active_alerts': alert_count,
                'status_message': self._generate_status_message(overall_status, pipeline_health, quality_score, alert_count),
                'recommendations': self._generate_recommendations(overall_status, pipeline_health, quality_score, alert_count)
            }

            yield system_status

        except Exception as e:
            logger.error(f"Error checking system status: {str(e)}")
            yield {
                'timestamp': datetime.utcnow().isoformat(),
                'overall_status': 'UNKNOWN',
                'error': str(e)
            }

    def _generate_status_message(self, status: str, pipeline_health: float, quality_score: float, alert_count: int) -> str:
        """Generate human-readable status message."""
        messages = {
            'HEALTHY': "All systems operating normally. Pipeline health and data quality are within acceptable ranges.",
            'WARNING': "Some systems require attention. Pipeline health or data quality metrics are below optimal levels.",
            'CRITICAL': "Immediate attention required. Critical issues detected in pipeline health or data quality."
        }

        base_message = messages.get(status, "Unknown system status")

        if alert_count > 0:
            base_message += f" {alert_count} active alert(s) require investigation."

        return base_message

    def _generate_recommendations(self, status: str, pipeline_health: float, quality_score: float, alert_count: int) -> List[str]:
        """Generate actionable recommendations."""
        recommendations = []

        if status == 'CRITICAL':
            recommendations.append("Immediately investigate pipeline failures and data quality issues")
            recommendations.append("Check system logs for error details")
            recommendations.append("Consider activating emergency response procedures")

        elif status == 'WARNING':
            if pipeline_health < 0.8:
                recommendations.append("Review pipeline configurations and resource allocation")
            if quality_score < 0.7:
                recommendations.append("Investigate data quality issues and validation rules")
            if alert_count > 0:
                recommendations.append("Review and address active alerts")

        else:  # HEALTHY
            recommendations.append("Continue regular monitoring and maintenance")
            recommendations.append("Consider performance optimization opportunities")

        return recommendations
