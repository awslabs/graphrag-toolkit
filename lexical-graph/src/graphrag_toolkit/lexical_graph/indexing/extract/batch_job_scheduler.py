# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

import logging
import threading
import time
from collections import deque
from dataclasses import dataclass, replace
from typing import Any, Callable, Deque, Generator, Iterable, List, Optional, Sequence, Tuple

from llama_index.core.schema import BaseNode

logger = logging.getLogger(__name__)

Stage = Callable[[List[BaseNode]], List[BaseNode]]

DEFAULT_REPORT_INTERVAL_SECONDS = 600
DEFAULT_POLL_SECONDS = 30
JOIN_TIMEOUT_SECONDS = 5


@dataclass
class FinishedJob:
    """The output of a job's last stage, with the tag the job was submitted under."""
    nodes: List[BaseNode]
    tag: Any = None


@dataclass
class _Job:
    nodes: List[BaseNode]
    tag: Any
    stage: int = 0


@dataclass
class SchedulerMetrics:
    """What a run did with its slots. All durations are seconds."""
    slots: int
    jobs_started: List[int]
    jobs_finished: List[int]
    jobs_failed: int = 0
    busy_seconds: float = 0.0
    wall_seconds: float = 0.0
    quota_wait_seconds: float = 0.0
    idle_no_work_seconds: float = 0.0
    idle_backpressure_seconds: float = 0.0

    @property
    def utilization(self) -> float:
        """The share of slot time that a slot held a job."""
        capacity = self.slots * self.wall_seconds
        return self.busy_seconds / capacity if capacity > 0 else 0.0

    def summary(self) -> str:
        return (
            f'Batch job scheduler [slots: {self.slots}, '
            f'jobs_started: {self.jobs_started}, jobs_finished: {self.jobs_finished}, '
            f'jobs_failed: {self.jobs_failed}, '
            f'busy_seconds: {self.busy_seconds:.1f}, wall_seconds: {self.wall_seconds:.1f}, '
            f'utilization: {self.utilization:.2f}, '
            f'quota_wait_seconds: {self.quota_wait_seconds:.1f}, '
            f'idle_no_work_seconds: {self.idle_no_work_seconds:.1f}, '
            f'idle_backpressure_seconds: {self.idle_backpressure_seconds:.1f}]'
        )


class BatchJobScheduler:
    """Runs jobs through a chain of stages on a fixed number of slots.

    A job is a list of nodes. A stage is a callable that takes a job's nodes
    and returns the nodes it produced; the output of one stage is the input of
    the next, and the output of the last stage is handed back to the caller.
    Each slot is a thread that holds one job, in whatever stage, until the stage
    returns. A stage that waits (for a Bedrock job, say) keeps its slot.

    The caller's thread feeds the jobs and receives the finished ones in
    :meth:`run`, so it is the only thread that touches the caller's own state.
    A free slot takes the job from the latest stage that has one, then from
    earlier stages (see :meth:`_next_job`): finished work moves on before new
    work starts, so the first results come early and few partial results wait.

    Two bounds keep memory in check, each ``queue_bound`` jobs (twice the
    slots by default): no more jobs are taken from the source while that many
    wait for the first stage, and no first-stage job starts while that many
    finished jobs wait for the caller.

    The first failure stops the run. Jobs not yet started are dropped, jobs
    already running finish, results that were ready are still handed back,
    and then the failure is raised. A stage is not retried here.
    """

    def __init__(
        self,
        stages: Sequence[Stage],
        num_slots: int,
        queue_bound: Optional[int] = None,
        quota_wait_probe: Optional[Callable[[], float]] = None,
        clock: Callable[[], float] = time.monotonic,
        report_interval_seconds: float = DEFAULT_REPORT_INTERVAL_SECONDS,
        poll_seconds: float = DEFAULT_POLL_SECONDS
    ):
        """
        Args:
            stages: The stage callables, first to last. At least one.
            num_slots: How many jobs run at once.
            queue_bound: The back-pressure bound. Defaults to twice the slots.
            quota_wait_probe: Called on a slot thread after each job, returns
                the seconds that job spent waiting for quota, counted apart
                from the time it was busy.
            clock: Seconds, monotonic. Replaceable so tests need no waiting.
            report_interval_seconds: How often the metrics line is logged.
            poll_seconds: The longest the caller's thread sleeps between checks.
        """
        if not stages:
            raise ValueError('At least one stage is required')
        if num_slots < 1:
            raise ValueError(f'num_slots must be >= 1 (got {num_slots})')

        self.stages = list(stages)
        self.num_slots = num_slots
        self.queue_bound = queue_bound if queue_bound is not None else 2 * num_slots
        self._quota_wait_probe = quota_wait_probe
        self._clock = clock
        self._report_interval_seconds = report_interval_seconds
        self._poll_seconds = poll_seconds

        self._condition = threading.Condition()
        self._queues: List[Deque[_Job]] = [deque() for _ in self.stages]
        self._finished: Deque[FinishedJob] = deque()
        self._running = 0
        self._closed = False
        self._stopped = False
        self._error: Optional[BaseException] = None
        self._last_tick = self._clock()
        self._started: Optional[float] = None
        self._ended: Optional[float] = None
        self._metrics = SchedulerMetrics(
            slots=num_slots,
            jobs_started=[0] * len(self.stages),
            jobs_finished=[0] * len(self.stages)
        )

    @property
    def metrics(self) -> SchedulerMetrics:
        with self._condition:
            self._tick()
            snapshot = replace(
                self._metrics,
                jobs_started=list(self._metrics.jobs_started),
                jobs_finished=list(self._metrics.jobs_finished)
            )
            if self._started is not None:
                snapshot.wall_seconds = (self._ended if self._ended is not None else self._clock()) - self._started
            return snapshot

    def _next_job(self) -> Optional[_Job]:
        """The job a free slot takes next, or None. The caller holds the lock.

        This is the whole priority rule: the latest stage first. The only
        exception is the first stage, which waits while the caller has
        ``queue_bound`` or more finished jobs it has not taken.
        """
        for stage in reversed(range(len(self.stages))):
            queue = self._queues[stage]
            if not queue:
                continue
            if stage == 0 and len(self._finished) >= self.queue_bound:
                continue
            return queue.popleft()
        return None

    def _tick(self):
        """Bring the time accounts up to date. Call before any state change, with the lock held."""
        if self._ended is not None:
            return
        now = self._clock()
        elapsed = now - self._last_tick
        self._last_tick = now
        if elapsed <= 0:
            return

        idle_slots = self.num_slots - self._running
        self._metrics.busy_seconds += self._running * elapsed
        if idle_slots:
            held_back = bool(self._queues[0]) and len(self._finished) >= self.queue_bound
            if held_back:
                self._metrics.idle_backpressure_seconds += idle_slots * elapsed
            else:
                self._metrics.idle_no_work_seconds += idle_slots * elapsed

    def _queued(self) -> int:
        return sum(len(queue) for queue in self._queues)

    def _fail(self, error: BaseException, job_failed: bool = False):
        """Record the first failure and stop starting jobs. The caller holds the lock.

        Only a stage that raised counts as a failed job, not the job source.
        """
        if job_failed:
            self._metrics.jobs_failed += 1
        if self._error is None:
            self._error = error
        self._stopped = True
        for queue in self._queues:
            queue.clear()
        self._condition.notify_all()

    def _slot(self):
        while True:
            with self._condition:
                while True:
                    if self._stopped:
                        return
                    job = self._next_job()
                    if job is not None:
                        break
                    if self._closed and self._running == 0 and not self._queued():
                        return
                    self._condition.wait()

                self._tick()
                self._running += 1
                self._metrics.jobs_started[job.stage] += 1
                # A queue just shrank, so the caller may feed again.
                self._condition.notify_all()

            output = None
            failure = None
            quota_wait = 0.0

            # A slot has to survive whatever its stage raises, SystemExit and
            # KeyboardInterrupt included: a thread that dies with its job still
            # counted as running leaves the caller waiting for it for ever. Such
            # an error is recorded like any other and raised in the caller's thread.
            try:
                output = self.stages[job.stage](job.nodes)
            except BaseException as e:
                failure = e

            try:
                if self._quota_wait_probe:
                    quota_wait = self._quota_wait_probe()
            except BaseException as e:
                failure = e if failure is None else failure

            with self._condition:
                try:
                    self._tick()
                finally:
                    self._running -= 1
                self._metrics.quota_wait_seconds += quota_wait
                if failure is not None:
                    self._fail(failure, job_failed=True)
                    continue
                self._metrics.jobs_finished[job.stage] += 1
                last = job.stage == len(self.stages) - 1
                # Nothing is left to extract from a job that produced no nodes.
                if last or not output:
                    self._finished.append(FinishedJob(nodes=output, tag=job.tag))
                elif not self._stopped:
                    self._queues[job.stage + 1].append(_Job(nodes=output, tag=job.tag, stage=job.stage + 1))
                self._condition.notify_all()

    def run(self, jobs: Iterable[Tuple[List[BaseNode], Any]]) -> Generator[FinishedJob, None, None]:
        """Run the jobs through the stages, yielding each as its last stage ends.

        Args:
            jobs: ``(nodes, tag)`` pairs. The iterable is read lazily, on this
                thread, only while fewer than ``queue_bound`` jobs wait for a
                slot. It may do real work (chunking) in ``__next__``.

        Yields:
            FinishedJob, in the order the jobs finish rather than the order
            they were submitted.

        Raises:
            The first error a stage, or the iterable, raised, after the jobs
            that were running have finished.
        """
        source = iter(jobs)
        exhausted = False
        last_report = self._last_tick = self._started = self._clock()

        threads = [
            threading.Thread(target=self._slot, name=f'batch-slot-{i}', daemon=True)
            for i in range(self.num_slots)
        ]
        for thread in threads:
            thread.start()

        interrupted = True
        try:
            while True:
                with self._condition:
                    ready = list(self._finished)
                    self._finished.clear()
                    can_feed = (
                        not exhausted
                        and self._error is None
                        and len(self._queues[0]) < self.queue_bound
                    )
                    if ready:
                        # First-stage jobs may have been waiting for the caller.
                        self._condition.notify_all()
                    elif not can_feed:
                        if self._running == 0 and (self._error is not None or (exhausted and not self._queued())):
                            break
                        self._condition.wait(timeout=self._poll_seconds)

                last_report = self._report_if_due(last_report)

                yield from ready

                if can_feed and not ready:
                    try:
                        nodes, tag = next(source)
                    except StopIteration:
                        exhausted = True
                        with self._condition:
                            self._closed = True
                            self._condition.notify_all()
                    except Exception as e:
                        with self._condition:
                            self._fail(e)
                    else:
                        with self._condition:
                            self._queues[0].append(_Job(nodes=nodes, tag=tag))
                            self._condition.notify_all()

            interrupted = False
        finally:
            with self._condition:
                self._stopped = True
                self._closed = True
                self._tick()
                self._ended = self._clock()
                self._condition.notify_all()
            # Running jobs cannot be interrupted. After a normal end none
            # remain; after an interrupt, do not wait for them forever, and do
            # not wait longer for many slots than for one.
            deadline = time.monotonic() + JOIN_TIMEOUT_SECONDS if interrupted else None
            for thread in threads:
                thread.join(timeout=None if deadline is None else max(deadline - time.monotonic(), 0))
                if thread.is_alive():
                    logger.warning(f'A batch slot is still running a job and was left behind [slot: {thread.name}]')

            logger.info(self.metrics.summary())

        if self._error is not None:
            raise self._error

    def _report_if_due(self, last_report: float) -> float:
        now = self._clock()
        if now - last_report < self._report_interval_seconds:
            return last_report
        logger.info(self.metrics.summary())
        return now
