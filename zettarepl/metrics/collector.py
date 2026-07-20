import logging

logger = logging.getLogger(__name__)


class ScopedReplicationTaskMetrics:
    def observe_step_success(self, duration):
        pass

    def observe_step_error(self, duration, error):
        pass

    def observe_replication_bytes(self, count):
        pass


class MetricsCollector:
    def observe_snapshot_creation(self, task_id, dataset, recursive, success, duration):
        pass

    def replication_task_metrics(self, task_id, source_dataset):
        return ScopedReplicationTaskMetrics()


class NullMetricsCollector(MetricsCollector):
    pass
