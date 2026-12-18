# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

import asyncio
import json
import logging
import os
import random
import threading
import time
from unittest.mock import Mock, patch

import pytest
from llama_index.core.schema import TextNode

from graphrag_toolkit.lexical_graph.indexing.extract import batch_job_scheduler
from graphrag_toolkit.lexical_graph.utils import LLMCache
from graphrag_toolkit.lexical_graph.indexing.extract.batch_config import BatchConfig
from graphrag_toolkit.lexical_graph.indexing.extract.batch_extractor_base import BatchExtractorBase
from graphrag_toolkit.lexical_graph.indexing.extract.batch_job_scheduler import (
    BatchJobScheduler,
    FinishedJob,
    SchedulerMetrics,
)

WAIT = 5


def make_job(name, size=1):
    return [TextNode(text=name, id_=f'{name}-{i}') for i in range(size)], name


def jobs_named(*names):
    return [make_job(name) for name in names]


def passthrough(nodes):
    return list(nodes)


class VirtualClock:
    def __init__(self):
        self.now = 0.0

    def __call__(self):
        return self.now

    def advance(self, seconds):
        self.now += seconds


def finished_tags(scheduler, jobs):
    return [finished.tag for finished in scheduler.run(jobs)]


class TestConstruction:
    def test_needs_a_stage(self):
        with pytest.raises(ValueError):
            BatchJobScheduler(stages=[], num_slots=1)

    def test_needs_a_slot(self):
        with pytest.raises(ValueError):
            BatchJobScheduler(stages=[passthrough], num_slots=0)

    def test_back_pressure_bound_is_twice_the_slots_by_default(self):
        assert BatchJobScheduler([passthrough], num_slots=3).queue_bound == 6
        assert BatchJobScheduler([passthrough], num_slots=3, queue_bound=1).queue_bound == 1


class TestStages:
    def test_every_job_passes_every_stage_in_order(self):
        def first(nodes):
            return [TextNode(text=n.text + '+1', id_=n.node_id) for n in nodes]

        def second(nodes):
            return [TextNode(text=n.text + '+2', id_=n.node_id) for n in nodes]

        def third(nodes):
            return [TextNode(text=n.text + '+3', id_=n.node_id) for n in nodes]

        scheduler = BatchJobScheduler([first, second, third], num_slots=2)
        results = list(scheduler.run(jobs_named('a', 'b', 'c')))

        assert sorted(r.tag for r in results) == ['a', 'b', 'c']
        assert all(r.nodes[0].text.endswith('+1+2+3') for r in results)
        assert scheduler.metrics.jobs_finished == [3, 3, 3]

    def test_a_job_with_no_output_skips_the_later_stages_and_is_still_returned(self):
        later = Mock(side_effect=passthrough)

        scheduler = BatchJobScheduler([lambda nodes: [], later], num_slots=1)
        results = list(scheduler.run(jobs_named('a')))

        assert results == [FinishedJob(nodes=[], tag='a')]
        later.assert_not_called()

    def test_no_jobs_ends_at_once(self):
        scheduler = BatchJobScheduler([passthrough], num_slots=2)

        assert list(scheduler.run([])) == []
        assert scheduler.metrics.jobs_started == [0]

    def test_a_single_stage_returns_each_job(self):
        scheduler = BatchJobScheduler([passthrough], num_slots=2)

        assert sorted(finished_tags(scheduler, jobs_named('a', 'b', 'c', 'd', 'e'))) == ['a', 'b', 'c', 'd', 'e']


class TestOverlap:
    def test_the_second_stage_starts_before_the_first_stage_siblings_end(self):
        second_stage_ran = threading.Event()

        def first(nodes):
            if nodes[0].text == 'slow':
                assert second_stage_ran.wait(WAIT), 'stage 2 never started while stage 1 was still running'
            return nodes

        def second(nodes):
            if nodes[0].text == 'fast':
                second_stage_ran.set()
            return nodes

        scheduler = BatchJobScheduler([first, second], num_slots=2)

        assert sorted(finished_tags(scheduler, jobs_named('slow', 'fast'))) == ['fast', 'slow']

    def test_a_slow_job_does_not_hold_up_the_others(self):
        release = threading.Event()
        done = []

        def stage(nodes):
            if nodes[0].text == 'slow':
                assert release.wait(WAIT)
            return nodes

        scheduler = BatchJobScheduler([stage], num_slots=2)
        results = scheduler.run(jobs_named('slow', 'a', 'b', 'c', 'd'))

        for _ in range(4):
            done.append(next(results).tag)
        assert sorted(done) == ['a', 'b', 'c', 'd']

        release.set()
        assert next(results).tag == 'slow'

    def test_fewer_jobs_than_slots_all_start_together(self):
        together = threading.Barrier(4, timeout=WAIT)

        def stage(nodes):
            together.wait()
            return nodes

        scheduler = BatchJobScheduler([stage], num_slots=6)

        assert len(list(scheduler.run(jobs_named('a', 'b', 'c', 'd')))) == 4

    def test_one_job_with_many_slots(self):
        scheduler = BatchJobScheduler([passthrough, passthrough], num_slots=8)

        assert finished_tags(scheduler, jobs_named('only')) == ['only']


class TestPriority:
    def test_a_free_slot_takes_the_latest_stage_first(self):
        scheduler = BatchJobScheduler([passthrough, passthrough, passthrough], num_slots=1)
        nodes, _ = make_job('x')
        with scheduler._condition:
            for stage in range(3):
                scheduler._queues[stage].append(batch_job_scheduler._Job(nodes=nodes, tag=stage, stage=stage))

            assert [scheduler._next_job().stage for _ in range(3)] == [2, 1, 0]
            assert scheduler._next_job() is None

    def test_finished_work_moves_on_before_new_work_starts(self):
        order = []

        def stage_one(nodes):
            order.append(('one', nodes[0].text))
            return nodes

        def stage_two(nodes):
            order.append(('two', nodes[0].text))
            return nodes

        scheduler = BatchJobScheduler([stage_one, stage_two], num_slots=1)
        list(scheduler.run(jobs_named('a', 'b', 'c')))

        assert order == [('one', 'a'), ('two', 'a'), ('one', 'b'), ('two', 'b'), ('one', 'c'), ('two', 'c')]

    def test_first_stage_waits_while_finished_jobs_are_not_taken(self):
        scheduler = BatchJobScheduler([passthrough, passthrough], num_slots=1, queue_bound=2)
        nodes, _ = make_job('x')
        with scheduler._condition:
            scheduler._queues[0].append(batch_job_scheduler._Job(nodes=nodes, tag='new'))
            scheduler._finished.extend([FinishedJob(nodes, 'f1'), FinishedJob(nodes, 'f2')])

            assert scheduler._next_job() is None

            scheduler._finished.popleft()

            assert scheduler._next_job().tag == 'new'

    def test_later_stages_are_never_held_by_the_bound(self):
        scheduler = BatchJobScheduler([passthrough, passthrough], num_slots=1, queue_bound=1)
        nodes, _ = make_job('x')
        with scheduler._condition:
            scheduler._queues[1].append(batch_job_scheduler._Job(nodes=nodes, tag='old', stage=1))
            scheduler._finished.extend([FinishedJob(nodes, 'f1'), FinishedJob(nodes, 'f2')])

            assert scheduler._next_job().tag == 'old'


class TestBackPressure:
    def test_the_source_is_read_only_while_the_queue_has_room(self):
        pulled = []
        release = threading.Event()

        def source():
            for i in range(20):
                pulled.append(i)
                yield make_job(f'j{i}')

        def stage(nodes):
            assert release.wait(WAIT)
            return nodes

        scheduler = BatchJobScheduler([stage], num_slots=1)
        results = scheduler.run(source())
        consumer = threading.Thread(target=lambda: list(results), daemon=True)
        consumer.start()

        deadline = time.monotonic() + WAIT
        while len(pulled) < 3 and time.monotonic() < deadline:
            time.sleep(0.002)
        time.sleep(0.05)

        # One job is running and two wait: that is the bound of twice one slot.
        assert len(pulled) == 3

        release.set()
        consumer.join(WAIT)
        assert len(pulled) == 20

    def test_time_with_no_job_to_take_is_counted_by_cause(self):
        clock = VirtualClock()
        scheduler = BatchJobScheduler([passthrough], num_slots=2, queue_bound=1, clock=clock)
        nodes, _ = make_job('x')

        with scheduler._condition:
            clock.advance(10)
            scheduler._tick()
            assert scheduler._metrics.idle_no_work_seconds == 20

            scheduler._queues[0].append(batch_job_scheduler._Job(nodes=nodes, tag='t'))
            scheduler._finished.append(FinishedJob(nodes, 'f'))
            clock.advance(5)
            scheduler._tick()

        assert scheduler._metrics.idle_backpressure_seconds == 10
        assert scheduler._metrics.idle_no_work_seconds == 20


class TestFailure:
    def test_the_first_error_is_raised_after_running_jobs_finish_and_nothing_new_starts(self):
        started = []
        second_running = threading.Event()
        scheduler_box = []

        def first(nodes):
            started.append(nodes[0].text)
            if nodes[0].text == 'bad':
                assert second_running.wait(WAIT)
                raise RuntimeError('job failed')
            second_running.set()
            deadline = time.monotonic() + WAIT
            while not scheduler_box[0]._stopped and time.monotonic() < deadline:
                time.sleep(0.001)
            return nodes

        second = Mock(side_effect=passthrough)

        scheduler = BatchJobScheduler([first, second], num_slots=2)
        scheduler_box.append(scheduler)

        with pytest.raises(RuntimeError, match='job failed'):
            list(scheduler.run(jobs_named('bad', 'good', 'later1', 'later2', 'later3', 'later4')))

        assert sorted(started) == ['bad', 'good']
        second.assert_not_called()
        assert not any(scheduler._queues)
        assert scheduler.metrics.jobs_failed == 1
        assert scheduler.metrics.jobs_finished == [1, 0]

    def test_results_that_were_ready_are_still_returned_before_the_error(self):
        def stage(nodes):
            if nodes[0].text == 'bad':
                time.sleep(0.05)
                raise RuntimeError('boom')
            return nodes

        scheduler = BatchJobScheduler([stage], num_slots=2)
        seen = []

        with pytest.raises(RuntimeError, match='boom'):
            for finished in scheduler.run(jobs_named('good', 'bad')):
                seen.append(finished.tag)

        assert seen == ['good']

    def test_only_the_first_error_is_raised(self):
        both_running = threading.Barrier(2, timeout=WAIT)

        def stage(nodes):
            both_running.wait()
            raise RuntimeError(f'failed {nodes[0].text}')

        scheduler = BatchJobScheduler([stage], num_slots=2)

        with pytest.raises(RuntimeError, match='failed'):
            list(scheduler.run(jobs_named('a', 'b')))

        assert scheduler.metrics.jobs_failed == 2

    def test_an_error_from_the_source_is_raised_after_the_drain(self):
        def source():
            yield make_job('a')
            raise ValueError('cannot cut')

        scheduler = BatchJobScheduler([passthrough], num_slots=1)

        with pytest.raises(ValueError, match='cannot cut'):
            list(scheduler.run(source()))

    def test_closing_the_generator_does_not_wait_forever_for_a_running_job(self, caplog):
        release = threading.Event()

        def stage(nodes):
            if nodes[0].text == 'slow':
                release.wait(WAIT)
            return nodes

        scheduler = BatchJobScheduler([stage], num_slots=2)
        results = scheduler.run(jobs_named('slow', 'fast', 'never'))

        assert next(results).tag == 'fast'

        with patch.object(batch_job_scheduler, 'JOIN_TIMEOUT_SECONDS', 0.01), \
                caplog.at_level(logging.WARNING, logger=batch_job_scheduler.__name__):
            results.close()

        assert 'left behind' in caplog.text
        release.set()


class TestMetrics:
    def test_busy_time_counts_a_slot_that_holds_a_job(self):
        clock = VirtualClock()

        def stage(nodes):
            clock.advance(10)
            return nodes

        scheduler = BatchJobScheduler([stage], num_slots=1, clock=clock)
        list(scheduler.run(jobs_named('a', 'b')))

        metrics = scheduler.metrics
        assert metrics.busy_seconds == 20
        assert metrics.wall_seconds == 20
        assert metrics.utilization == 1.0
        assert metrics.jobs_started == [2]

    def test_quota_wait_is_read_from_the_probe_after_each_job(self):
        scheduler = BatchJobScheduler([passthrough], num_slots=1, quota_wait_probe=lambda: 2.5)
        list(scheduler.run(jobs_named('a', 'b', 'c')))

        assert scheduler.metrics.quota_wait_seconds == 7.5

    def test_the_metrics_line_is_logged_at_the_end(self, caplog):
        scheduler = BatchJobScheduler([passthrough], num_slots=2)

        with caplog.at_level(logging.INFO, logger=batch_job_scheduler.__name__):
            list(scheduler.run(jobs_named('a')))

        line = caplog.records[-1].getMessage()
        assert 'slots: 2' in line
        for part in ('busy_seconds', 'wall_seconds', 'utilization', 'quota_wait_seconds',
                     'idle_no_work_seconds', 'idle_backpressure_seconds'):
            assert part in line

    def test_the_metrics_line_is_logged_again_after_the_report_interval(self, caplog):
        clock = VirtualClock()
        def stage(nodes):
            clock.advance(700)
            return nodes

        scheduler = BatchJobScheduler([stage], num_slots=1, clock=clock, report_interval_seconds=600)

        with caplog.at_level(logging.INFO, logger=batch_job_scheduler.__name__):
            list(scheduler.run(jobs_named('a', 'b')))

        lines = [r for r in caplog.records if r.getMessage().startswith('Batch job scheduler')]
        assert len(lines) >= 2

    def test_utilization_is_zero_before_any_time_passes(self):
        assert SchedulerMetrics(slots=2, jobs_started=[0], jobs_finished=[0]).utilization == 0.0

    def test_time_stops_counting_when_the_run_has_ended(self):
        clock = VirtualClock()
        scheduler = BatchJobScheduler([passthrough], num_slots=1, clock=clock)
        list(scheduler.run(jobs_named('a')))

        before = scheduler.metrics
        clock.advance(1000)
        after = scheduler.metrics

        assert before.idle_no_work_seconds == after.idle_no_work_seconds
        assert before.wall_seconds == after.wall_seconds


# --- One extractor shared by every slot -------------------------------------

MODULE = 'graphrag_toolkit.lexical_graph.indexing.extract.batch_extractor_base'


class _SharedExtractor(BatchExtractorBase):

    @classmethod
    def class_name(cls) -> str:
        return '_SharedExtractor'

    def _get_json(self, node, llm, inference_parameters):
        return {'recordId': node.node_id, 'modelInput': {}}

    def _run_non_batch_extractor(self, nodes):
        return []

    def _update_node(self, node, node_metadata_map):
        node.metadata['extracted'] = node_metadata_map[node.node_id]
        return node


def _shared_extractor(tmp_path):
    cache = Mock(spec=LLMCache)
    cache.llm = Mock(_get_all_kwargs=lambda: {})
    cache.model = 'anthropic.claude-x'

    return _SharedExtractor(
        batch_config=BatchConfig(
            role_arn='arn:role', region='us-east-1', bucket_name='b',
            max_batch_size=100, max_num_concurrent_batches=1,
        ),
        llm=cache,
        prompt_template='{text}',
        batch_inference_dir=str(tmp_path),
        description='topic',
    )


class TestOneExtractorOnManySlots:
    def test_four_slots_can_run_one_extractor_at_once(self, tmp_path):
        extractor = _shared_extractor(tmp_path)
        all_submitted = threading.Barrier(4, timeout=WAIT)

        def submit(*args, **kwargs):
            all_submitted.wait()

        def echo_inputs(output_dir, input_filename, llm, **kwargs):
            with open(os.path.join(os.path.dirname(output_dir), 'inputs', input_filename)) as f:
                ids = [json.loads(line)['recordId'] for line in f]
            return [(i, f'text of {i}') for i in ids]

        jobs = [make_job(f'job{j}', size=100) for j in range(4)]

        with (
            patch(f'{MODULE}.GraphRAGConfig'),
            patch(f'{MODULE}.create_and_run_batch_job', side_effect=submit) as create,
            patch(f'{MODULE}.download_output_files'),
            patch(f'{MODULE}.process_batch_output_sync', side_effect=echo_inputs),
        ):
            scheduler = BatchJobScheduler([lambda nodes: extractor(nodes)], num_slots=4)
            results = list(scheduler.run(jobs))

        assert create.call_count == 4
        assert sorted(r.tag for r in results) == ['job0', 'job1', 'job2', 'job3']

        for result in results:
            assert len(result.nodes) == 100
            assert all(n.node_id.startswith(result.tag + '-') for n in result.nodes)

        by_id = {n.node_id: n for r in results for n in r.nodes}
        assert by_id['job0-0'].metadata['extracted'] == 'text of job0-0'
        assert len(by_id) == 400


def slot_threads():
    return {t for t in threading.enumerate() if t.name.startswith('batch-slot-') and t.is_alive()}


def wait_until(condition, timeout=WAIT):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if condition():
            return True
        time.sleep(0.005)
    return condition()


def run_on_a_thread(fn, timeout=WAIT):
    """Run fn on a thread. Returns (hung, outcome) so a run that never ends fails the test, not the suite."""
    outcome = {}

    def target():
        try:
            outcome['value'] = fn()
        except BaseException as e:
            outcome['error'] = e

    thread = threading.Thread(target=target, daemon=True)
    thread.start()
    thread.join(timeout)
    return thread.is_alive(), outcome


def tag_of(nodes):
    return nodes[0].node_id.rsplit('-', 1)[0]


class TestRandomRuns:
    @pytest.mark.parametrize('seed', range(60))
    def test_random_durations_and_failures_end_cleanly(self, seed):
        rng = random.Random(seed)
        num_stages = rng.randint(1, 3)
        num_slots = rng.randint(1, 4)
        names = [f'j{i}' for i in range(rng.randint(0, 14))]
        delays = {(n, k): rng.random() * 0.004 for n in names for k in range(num_stages)}
        failures = {(n, k) for n in names for k in range(num_stages) if rng.random() < 0.04}
        calls = []
        lock = threading.Lock()

        def make_stage(k):
            def stage(nodes):
                name = tag_of(nodes)
                with lock:
                    calls.append((name, k))
                time.sleep(delays[(name, k)])
                if (name, k) in failures:
                    raise RuntimeError(f'{name}@{k}')
                return [TextNode(text=f'{n.text}>{k}', id_=n.node_id) for n in nodes]
            return stage

        before = slot_threads()
        scheduler = BatchJobScheduler([make_stage(k) for k in range(num_stages)], num_slots=num_slots)
        received = []

        def consume():
            for finished in scheduler.run(make_job(n, size=rng.randint(1, 3)) for n in names):
                received.append(finished)

        hung, outcome = run_on_a_thread(consume)

        assert not hung
        assert wait_until(lambda: slot_threads() <= before)

        tags = [f.tag for f in received]
        assert len(tags) == len(set(tags))
        assert set(tags) <= set(names)

        for finished in received:
            assert [n.text.split('>', 1)[1] for n in finished.nodes][0] == '>'.join(str(k) for k in range(num_stages))

        # A job never reaches a stage before the one ahead of it succeeded.
        for name, k in calls:
            assert all((name, j) in calls and (name, j) not in failures for j in range(k))

        if failures:
            assert 'error' in outcome
        if 'error' in outcome:
            assert isinstance(outcome['error'], RuntimeError)
            assert tuple(str(outcome['error']).split('@')) in {(n, str(k)) for n, k in failures}
        else:
            assert sorted(tags) == sorted(names)

        metrics = scheduler.metrics
        capacity = metrics.slots * metrics.wall_seconds
        assert metrics.busy_seconds <= capacity + 0.01
        assert metrics.busy_seconds + metrics.idle_no_work_seconds + metrics.idle_backpressure_seconds <= capacity + 0.01


class TestAbandonedRuns:
    def test_a_consumer_that_stops_early_leaves_no_slot_behind(self):
        before = slot_threads()
        scheduler = BatchJobScheduler([lambda nodes: (time.sleep(0.002), nodes)[1]] * 2, num_slots=3)
        results = scheduler.run(make_job(f'j{i}') for i in range(200))

        for _, _ in zip(range(2), results):
            pass
        results.close()

        assert wait_until(lambda: slot_threads() <= before)
        assert scheduler.metrics.jobs_started[0] < 200

    def test_a_running_job_ends_its_slot_once_it_returns_after_the_run_was_closed(self):
        before = slot_threads()
        release = threading.Event()

        def stage(nodes):
            if tag_of(nodes) == 'slow':
                release.wait(WAIT)
            return nodes

        scheduler = BatchJobScheduler([stage], num_slots=2)
        results = scheduler.run(jobs_named('slow', 'fast', 'never'))
        next(results)

        with patch.object(batch_job_scheduler, 'JOIN_TIMEOUT_SECONDS', 0.01):
            results.close()
        release.set()

        assert wait_until(lambda: slot_threads() <= before)

    def test_an_interrupt_in_the_source_ends_the_run_and_its_slots(self):
        before = slot_threads()

        def source():
            yield make_job('a')
            yield make_job('b')
            raise KeyboardInterrupt()

        scheduler = BatchJobScheduler([passthrough], num_slots=2)
        hung, outcome = run_on_a_thread(lambda: list(scheduler.run(source())))

        assert not hung
        assert isinstance(outcome['error'], KeyboardInterrupt)
        assert wait_until(lambda: slot_threads() <= before)

    def test_an_error_from_the_source_after_many_jobs_still_ends_every_slot(self):
        before = slot_threads()

        def source():
            for i in range(30):
                yield make_job(f'j{i}')
            raise ValueError('cut failed')

        scheduler = BatchJobScheduler([passthrough, passthrough], num_slots=3)
        hung, outcome = run_on_a_thread(lambda: list(scheduler.run(source())))

        assert not hung
        assert isinstance(outcome['error'], ValueError)
        assert wait_until(lambda: slot_threads() <= before)


class TestAnErrorOutsideTheStage:
    def test_a_quota_probe_that_raises_does_not_hang_the_run(self):
        def probe():
            raise RuntimeError('probe failed')

        scheduler = BatchJobScheduler([passthrough], num_slots=1, quota_wait_probe=probe, poll_seconds=0.05)
        hung, outcome = run_on_a_thread(lambda: list(scheduler.run(jobs_named('a', 'b'))), timeout=2)

        assert not hung
        assert isinstance(outcome.get('error'), RuntimeError)

    @pytest.mark.parametrize('error', [KeyboardInterrupt, SystemExit])
    def test_a_stage_that_raises_a_non_exception_error_does_not_hang_the_run(self, error):
        def stage(nodes):
            raise error()

        scheduler = BatchJobScheduler([stage], num_slots=1, poll_seconds=0.05)
        hung, outcome = run_on_a_thread(lambda: list(scheduler.run(jobs_named('a', 'b'))), timeout=2)

        assert not hung
        assert 'error' in outcome


class TestWhatIsRaisedInTheCallersThread:
    @pytest.mark.parametrize('error', [KeyboardInterrupt, SystemExit, asyncio.CancelledError])
    def test_an_error_that_is_not_an_exception_is_raised_as_it_is(self, error):
        def stage(nodes):
            raise error()

        scheduler = BatchJobScheduler([stage], num_slots=2, poll_seconds=0.05)
        hung, outcome = run_on_a_thread(lambda: list(scheduler.run(jobs_named('a', 'b'))), timeout=2)

        assert not hung
        assert isinstance(outcome['error'], error)
        assert scheduler.metrics.jobs_failed >= 1

    def test_the_jobs_already_running_finish_before_the_error_is_raised(self):
        scheduler_box = []

        def stage(nodes):
            if tag_of(nodes) == 'bad':
                raise SystemExit(3)
            deadline = time.monotonic() + WAIT
            while not scheduler_box[0]._stopped and time.monotonic() < deadline:
                time.sleep(0.001)
            return nodes

        scheduler = BatchJobScheduler([stage], num_slots=2)
        scheduler_box.append(scheduler)
        seen = []

        def consume():
            for finished in scheduler.run(jobs_named('good', 'bad')):
                seen.append(finished.tag)

        hung, outcome = run_on_a_thread(consume, timeout=3)

        assert not hung
        assert isinstance(outcome['error'], SystemExit)
        assert seen == ['good']

    def test_an_error_from_the_job_source_is_not_counted_as_a_failed_job(self):
        def source():
            yield make_job('a')
            raise ValueError('cannot cut')

        scheduler = BatchJobScheduler([passthrough], num_slots=1)

        with pytest.raises(ValueError):
            list(scheduler.run(source()))

        assert scheduler.metrics.jobs_failed == 0


class TestAnInterruptDoesNotWaitForEverySlotInTurn:
    def test_the_slots_share_one_deadline(self):
        release = threading.Event()

        def stage(nodes):
            if tag_of(nodes) != 'fast':
                release.wait(WAIT)
            return nodes

        scheduler = BatchJobScheduler([stage], num_slots=5)
        results = scheduler.run(jobs_named('slow1', 'slow2', 'slow3', 'slow4', 'fast'))
        assert next(results).tag == 'fast'

        with patch.object(batch_job_scheduler, 'JOIN_TIMEOUT_SECONDS', 0.3):
            started = time.monotonic()
            results.close()
            elapsed = time.monotonic() - started
        release.set()

        assert elapsed < 1.0


class TestStagesAreGeneric:
    def test_three_stages_with_a_free_slot_always_take_the_latest_stage(self):
        order = []
        all_fed = threading.Event()

        def stage_for(k):
            def stage(nodes):
                if (tag_of(nodes), k) == ('a', 0):
                    assert all_fed.wait(WAIT)
                order.append((tag_of(nodes), k))
                return nodes
            return stage

        def source():
            yield make_job('a')
            yield make_job('b')
            yield make_job('c')
            all_fed.set()

        scheduler = BatchJobScheduler([stage_for(k) for k in range(3)], num_slots=1, queue_bound=10)
        assert sorted(f.tag for f in scheduler.run(source())) == ['a', 'b', 'c']

        assert order[:3] == [('a', 0), ('a', 1), ('a', 2)]
        assert [k for name, k in order if name == 'b'] == [0, 1, 2]
        assert order.index(('b', 2)) < order.index(('c', 0))

    def test_one_job_one_slot_two_hundred_jobs_and_empty_output_in_the_middle(self):
        def drop_odd(nodes):
            return [] if int(tag_of(nodes)[1:]) % 2 else nodes

        scheduler = BatchJobScheduler([passthrough, drop_odd, passthrough], num_slots=2)
        results = list(scheduler.run(make_job(f'j{i}') for i in range(200)))

        assert len(results) == 200
        assert sum(1 for r in results if r.nodes) == 100
        assert scheduler.metrics.jobs_finished == [200, 200, 100]


class TestAStalledConsumer:
    def test_work_ahead_of_a_consumer_that_does_not_take_results_is_bounded(self):
        num_slots = 2
        fed = []
        stalled = threading.Event()
        release = threading.Event()

        def source():
            for i in range(300):
                fed.append(i)
                yield make_job(f'j{i}')

        scheduler = BatchJobScheduler([passthrough, passthrough], num_slots=num_slots)
        taken = []

        def consume():
            for finished in scheduler.run(source()):
                taken.append(finished)
                if len(taken) == 1:
                    stalled.set()
                    release.wait(WAIT)

        thread = threading.Thread(target=consume, daemon=True)
        thread.start()
        assert stalled.wait(WAIT)

        def settled():
            started = scheduler.metrics.jobs_started[:]
            time.sleep(0.1)
            return started == scheduler.metrics.jobs_started

        assert wait_until(settled)

        bound = scheduler.queue_bound
        live = len(fed) - len(taken)
        assert live <= 3 * bound + 3 * num_slots
        assert scheduler.metrics.jobs_started[0] <= bound + 2 * num_slots + len(taken) + 1

        release.set()
        thread.join(WAIT)
        assert not thread.is_alive()
        assert len(taken) == 300


class TestNoThreadIsLeftBehind:
    @pytest.mark.parametrize('error', [SystemExit, KeyboardInterrupt, GeneratorExit, asyncio.CancelledError])
    @pytest.mark.parametrize('where', ['stage', 'probe'])
    def test_an_error_that_is_not_an_exception_is_raised_in_the_caller_and_no_thread_remains(self, error, where):
        before = set(threading.enumerate())
        calls = []

        def stage(nodes):
            if where == 'stage' and tag_of(nodes) == 'j3':
                raise error()
            return nodes

        def probe():
            calls.append(1)
            if where == 'probe' and len(calls) == 4:
                raise error()
            return 0.0

        scheduler = BatchJobScheduler([stage, stage], num_slots=3, quota_wait_probe=probe, poll_seconds=0.05)
        hung, outcome = run_on_a_thread(lambda: list(scheduler.run(jobs_named(*[f'j{i}' for i in range(20)]))))

        assert not hung
        assert isinstance(outcome['error'], error)
        assert wait_until(lambda: set(threading.enumerate()) <= before)
