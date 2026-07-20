import logging
import queue
import subprocess
import threading

from zettarepl.transport.async_exec_tee import AsyncExecTee, DataEvent, DataDrainEvent, ExitEvent, ExceptionEvent
from zettarepl.transport.interface import ExecException
from zettarepl.utils.shlex import pipe

logger = logging.getLogger(__name__)

CHUNK_SIZE = 256 * 1024


class CountingAsyncExecTee:
    def __init__(self, shell, send_cmd, recv_cmd, task_metrics, encoding="utf8"):
        self.send_cmd = send_cmd
        self.recv_cmd = recv_cmd
        self.task_metrics = task_metrics
        self.encoding = encoding

        self.queue = queue.Queue()
        self.send_proc = None
        self.recv_proc = None
        self.output = ""
        self.returncode = None
        self.complete_event = threading.Event()

    def run(self):
        self.recv_proc = subprocess.Popen(self.recv_cmd,
                                          stdin=subprocess.PIPE,
                                          stdout=subprocess.PIPE,
                                          stderr=subprocess.STDOUT)

        self.send_proc = subprocess.Popen(self.send_cmd,
                                          stdout=subprocess.PIPE,
                                          stderr=subprocess.PIPE)

        threading.Thread(daemon=True, name=f"throughput.pipe_and_count",
                         target=self._pipe_and_count).start()

        threading.Thread(daemon=True, name=f"throughput.read_send_stderr",
                         target=self._read_send_stderr).start()

        threading.Thread(daemon=True, name=f"throughput.read_recv_stdout",
                         target=self._read_recv_stdout).start()

        threading.Thread(daemon=True, name=f"throughput.wait",
                         target=self._wait_processes).start()

    def _pipe_and_count(self):
        try:
            while True:
                chunk = self.send_proc.stdout.read(CHUNK_SIZE)
                if not chunk:
                    break
                self.task_metrics.observe_replication_bytes(len(chunk))
                self.recv_proc.stdin.write(chunk)
        except Exception as e:
            logger.warning("Error in throughput pipe: %r", e)
        finally:
            self.send_proc.stdout.close()
            self.recv_proc.stdin.close()

    def _wait_processes(self):
        def wait_for(proc):
            try:
                proc.wait()
            except Exception as e:
                self.queue.put(ExceptionEvent(e))

        t1 = threading.Thread(target=wait_for, args=(self.send_proc,))
        t2 = threading.Thread(target=wait_for, args=(self.recv_proc,))
        t1.start()
        t2.start()
        t1.join()
        t2.join()

        combined = max(
            self.send_proc.returncode if self.send_proc.returncode is not None else -1,
            self.recv_proc.returncode if self.recv_proc.returncode is not None else -1,
        )
        self.queue.put(ExitEvent(combined))

    def _read_send_stderr(self):
        try:
            for line in iter(self.send_proc.stderr.readline, b""):
                self.queue.put(DataEvent(line.decode(self.encoding, errors="replace")))
        finally:
            self.send_proc.stderr.close()

    def _read_recv_stdout(self):
        try:
            for line in iter(self.recv_proc.stdout.readline, b""):
                self.queue.put(DataEvent(line.decode(self.encoding, errors="replace")))
        finally:
            self.recv_proc.stdout.close()
            self.queue.put(DataDrainEvent())

    def wait(self, timeout=None):
        data_drained = False
        exit_event = None

        while not (data_drained and exit_event is not None):
            event = self.queue.get()

            if isinstance(event, DataEvent):
                self.output += event.data

            if isinstance(event, DataDrainEvent):
                data_drained = True

            if isinstance(event, ExitEvent):
                exit_event = event

            if isinstance(event, ExceptionEvent):
                raise event.exception

        if exit_event.returncode == 0:
            return self.output

        raise ExecException(exit_event.returncode, self.output)

    def stop(self):
        for proc in (self.send_proc, self.recv_proc):
            if proc is not None:
                proc.terminate()
                try:
                    proc.wait(10)
                except subprocess.TimeoutExpired:
                    proc.kill()

    def head(self, callback, timeout):
        while True:
            try:
                event = self.queue.get(timeout=timeout)
            except queue.Empty:
                self.stop()
                raise TimeoutError("Timeout in head()") from None

            if isinstance(event, DataEvent):
                try:
                    result = callback(event.data)
                except Exception:
                    self.stop()
                    raise

                if result is not None:
                    return result

                self.output += event.data

            if isinstance(event, ExitEvent):
                if event.returncode == 0:
                    raise PrematureExit(self.output)

                raise ExecException(event.returncode, self.output)

            if isinstance(event, ExceptionEvent):
                self.stop()
                raise event.exception


class PrematureExit(Exception):
    def __init__(self, stdout):
        self.stdout = stdout


def create_async_exec_factory(measure_throughput):
    if measure_throughput:
        def factory(shell, send_cmd, recv_cmd, task_metrics):
            return CountingAsyncExecTee(shell, send_cmd, recv_cmd, task_metrics)
        return factory
    else:
        def factory(shell, send_cmd, recv_cmd, task_metrics):
            return AsyncExecTee(shell, pipe(send_cmd, recv_cmd))
        return factory
