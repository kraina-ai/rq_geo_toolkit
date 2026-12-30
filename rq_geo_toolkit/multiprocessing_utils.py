"""Utilities for multiprocessing."""

import multiprocessing
import signal
import sys
import traceback
from time import monotonic, sleep
from typing import Any, Optional

from rq_geo_toolkit._system_memory import get_memory_status
from rq_geo_toolkit.constants import MEMORY_1GB

FREE_MEMORY_TIMEOUT_SECONDS = 10


class WorkerProcess(multiprocessing.Process):
    """Dedicated class for running processes with catching exceptions."""

    def __init__(self, *args: Any, **kwargs: Any):
        """Initialize the process."""
        multiprocessing.Process.__init__(self, *args, **kwargs)
        self._pconn, self._cconn = multiprocessing.Pipe()
        self._exception: Optional[tuple[Exception, str]] = None

    def run(self) -> None:  # pragma: no cover
        """Run the process."""
        try:
            multiprocessing.Process.run(self)
            self._cconn.send(None)
        except Exception as e:
            tb: str = traceback.format_exc()
            self._cconn.send((e, tb))

    @property
    def exception(self) -> Optional[tuple[Exception, str]]:
        """Return the exception if occured."""
        if self._pconn.poll():
            self._exception = self._pconn.recv()
        return self._exception


def raise_for_exit_code(process: multiprocessing.Process) -> None:
    """Raise an error if a finished process failed without reporting an exception."""
    if process.exitcode:
        # the OOM killer sends SIGKILL; Windows exit codes don't show the cause
        if sys.platform == "win32" or process.exitcode == -signal.SIGKILL:
            raise MemoryError()
        raise RuntimeError(f"Process failed with exit code {process.exitcode}.")


def wait_for_free_memory(total_bytes_override: int | None = None) -> float:
    """
    Wait until the memory usage drops below the threshold and return the threshold in percent.

    The system can still report memory of a just terminated process as used. Without waiting, each
    retry would be stopped right after the start because of the memory used by the previous one.
    Returns after a timeout even if the memory is still used, since other processes can occupy it.
    """
    actual_memory = get_memory_status(total_bytes_override=total_bytes_override)
    percentage_threshold: float = 95
    if (actual_memory.total_bytes * 0.05) > MEMORY_1GB:  # pragma: no cover
        percentage_threshold = (
            100 * (actual_memory.total_bytes - MEMORY_1GB) / actual_memory.total_bytes
        )

    deadline = monotonic() + FREE_MEMORY_TIMEOUT_SECONDS
    while actual_memory.percent_used > percentage_threshold and monotonic() < deadline:
        sleep(0.1)
        actual_memory = get_memory_status(total_bytes_override=total_bytes_override)

    return percentage_threshold


def run_process_with_memory_monitoring(
    process: WorkerProcess,
    total_bytes_override: int | None = None,
) -> None:
    """
    Start a process and monitor the memory usage.

    Raises exceptions reported within process.
    """
    percentage_threshold = wait_for_free_memory(total_bytes_override=total_bytes_override)
    process.start()

    sleep_time = 0.1
    while process.is_alive():
        actual_memory = get_memory_status(total_bytes_override=total_bytes_override)
        if actual_memory.percent_used > percentage_threshold:  # pragma: no cover
            process.terminate()
            process.join()
            raise MemoryError()

        sleep(sleep_time)
        sleep_time = min(sleep_time + 0.1, 1.0)

    if process.exception:
        error, traceback = process.exception
        msg = f"{error}\n\nOriginal {traceback}"
        raise type(error)(msg)

    raise_for_exit_code(process)
