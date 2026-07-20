import logging

from .collector import NullMetricsCollector
from .throughput import create_async_exec_factory

logger = logging.getLogger(__name__)


def create_metrics_collector(metrics_config):
    if not metrics_config or not metrics_config.get("collect"):
        return NullMetricsCollector()

    try:
        from .prometheus import PrometheusMetricsCollector

        return PrometheusMetricsCollector()
    except ImportError:
        logger.warning(
            "prometheus-client is not installed, falling back to null metrics collector"
        )
        return NullMetricsCollector()
