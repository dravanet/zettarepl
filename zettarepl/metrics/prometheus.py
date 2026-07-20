import logging

from .collector import MetricsCollector

logger = logging.getLogger(__name__)


class ScopedReplicationTaskMetrics:
    def __init__(self, collector, task_id, source_dataset):
        self._hist_step_success = collector._replication_step_duration.labels(
            replication_id=task_id, source_dataset=source_dataset, status="success"
        )
        self._hist_step_error = collector._replication_step_duration.labels(
            replication_id=task_id, source_dataset=source_dataset, status="error"
        )
        self._cnt_bytes = collector._replication_bytes_total.labels(
            replication_id=task_id, source_dataset=source_dataset
        )

    def observe_step_success(self, duration):
        self._hist_step_success.observe(duration)

    def observe_step_error(self, duration, error):
        self._hist_step_error.observe(duration)

    def observe_replication_bytes(self, count):
        self._cnt_bytes.inc(count)


class PrometheusMetricsCollector(MetricsCollector):
    def __init__(self):
        try:
            import prometheus_client
        except ImportError:
            logger.warning("prometheus-client is not installed, metrics will not be collected")
            raise

        self._snapshot_creation_duration = prometheus_client.Histogram(
            "zettarepl_snapshot_creation_duration_seconds",
            "Snapshot creation duration in seconds",
            ["snapshot_id", "dataset", "recursive", "success"],
            buckets=(0.1, 0.5, 1.0, 2.0, 5.0, 10.0, 30.0, 60.0, float("inf")),
        )

        self._replication_step_duration = prometheus_client.Histogram(
            "zettarepl_replication_step_duration_seconds",
            "Replication step duration in seconds",
            ["replication_id", "source_dataset", "status"],
            buckets=(1.0, 5.0, 10.0, 30.0, 60.0, 120.0, 300.0, 600.0, 1800.0, 3600.0, float("inf")),
        )

        self._replication_bytes_total = prometheus_client.Counter(
            "zettarepl_replication_task_bytes_total",
            "Total bytes transferred during replication",
            ["replication_id", "source_dataset"],
        )

    def observe_snapshot_creation(self, task_id, dataset, recursive, success, duration):
        self._snapshot_creation_duration.labels(
            snapshot_id=task_id,
            dataset=dataset,
            recursive=str(recursive),
            success=str(success),
        ).observe(duration)

    def replication_task_metrics(self, task_id, source_dataset):
        return ScopedReplicationTaskMetrics(self, task_id, source_dataset)
