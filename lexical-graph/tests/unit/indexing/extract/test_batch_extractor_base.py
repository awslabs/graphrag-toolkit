# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

import json
import logging
import os
import re
import threading
import time
from concurrent.futures import ThreadPoolExecutor
import pytest
from dataclasses import replace
from unittest.mock import Mock, patch
from llama_index.core.schema import TextNode
from graphrag_toolkit.lexical_graph import BatchJobError
from graphrag_toolkit.lexical_graph.utils import LLMCache
from graphrag_toolkit.lexical_graph.indexing.extract.run_manifest import (
    COMPLETE,
    SUBMITTED,
    PartitionRecord,
    partition_id,
)
from graphrag_toolkit.lexical_graph.indexing.extract.batch_extractor_base import BatchExtractorBase
from graphrag_toolkit.lexical_graph.indexing.extract.batch_config import BatchConfig


class ConcreteBatchExtractor(BatchExtractorBase):
    """Concrete implementation for testing."""
    
    @classmethod
    def class_name(cls) -> str:
        return "ConcreteBatchExtractor"
    
    def _get_json(self, node, llm, inference_parameters):
        """Mock implementation of _get_json."""
        return {}
    
    def _run_non_batch_extractor(self, nodes):
        """Mock implementation of _run_non_batch_extractor."""
        return []
    
    def _update_node(self, node: TextNode, node_metadata_map):
        """Mock implementation of _update_node."""
        return node


class TestBatchExtractorBaseInitialization:
    """Tests for BatchExtractorBase initialization."""
    
    def test_class_name_abstract(self):
        """Verify class_name is implemented in concrete class."""
        assert ConcreteBatchExtractor.class_name() == "ConcreteBatchExtractor"
    
class TestBatchExtractorBaseHelperMethods:
    """Tests for BatchExtractorBase helper methods."""
    
class TestBatchExtractorBaseUpdateNode:
    """Tests for _update_node method."""
    
    pass


# --- What a restart does with a partition an earlier run submitted -----------
#
# The decision is the expensive one in the feature: invoking the model again
# costs the job a second time, and skipping a job that produced nothing loses
# the chunks it was meant to extract.

MODULE = 'graphrag_toolkit.lexical_graph.indexing.extract.batch_extractor_base'


class _Extractor(BatchExtractorBase):
    """The smallest extractor that can run a batch."""

    @classmethod
    def class_name(cls) -> str:
        return '_Extractor'

    def _get_json(self, node, llm, inference_parameters):
        return {'recordId': node.node_id, 'modelInput': {}}

    def _run_non_batch_extractor(self, nodes):
        return []

    def _update_node(self, node, node_metadata_map):
        return node


def _extractor(manifest_store=None, tmp_path=None, key_prefix=None):
    return _Extractor(
        batch_config=BatchConfig(
            role_arn='arn:role', region='us-east-1', bucket_name='b', key_prefix=key_prefix
        ),
        llm=_llm(),
        prompt_template='{text}',
        batch_inference_dir=str(tmp_path),
        description='topic',
        manifest_store=manifest_store,
    )


def _llm():
    """An LLM cache that answers what the batch path asks of it, and nothing more."""
    llm = Mock(spec=LLMCache)
    llm.llm = Mock(_get_all_kwargs=lambda: {})
    llm.model = 'anthropic.claude-x'
    return llm


def _nodes():
    return [TextNode(text=f'text {i}', id_=f'c{i}') for i in range(3)]


def _extracted(count=3):
    """An output describing the first count nodes of the batch."""
    return [(f'c{i}', 'extracted') for i in range(count)]


def _store(record=None):
    store = Mock()
    store.run_id = 'run-1'
    store.read.return_value = record
    store.written = []
    store.write.side_effect = lambda r, s3_client: store.written.append(r)
    return store


def _record(state, attempt=1, **kwargs):
    return PartitionRecord(
        partition_id=partition_id([n.node_id for n in _nodes()], stage='topic'),
        attempt=attempt, state=state,
        job_arn='arn:job', output_path='out/', input_filename='in.jsonl',
        **kwargs
    )


def _run(extractor, bedrock_client=None):
    with (
        patch(f'{MODULE}.create_and_run_batch_job') as submit,
        patch(f'{MODULE}.download_output_files'),
        patch(f'{MODULE}.process_batch_output_sync', return_value=_extracted()),
    ):
        results = list(extractor._process_single_batch(
            0, _nodes(), Mock(), bedrock_client or Mock()
        ))

    return results, submit


class TestARunThatKeepsNoRecord:

    def test_it_submits_without_asking(self, tmp_path):
        results, submit = _run(_extractor(tmp_path=tmp_path))

        assert submit.called
        assert results == _extracted()

    def test_the_job_keeps_its_timestamped_name(self, tmp_path):
        _, submit = _run(_extractor(tmp_path=tmp_path))

        assert submit.call_args.kwargs['job_name'] is None
        assert submit.call_args.kwargs['on_submitted'] is None


class TestAPartitionNoRunHasTouched:

    def test_it_is_submitted_as_the_first_attempt(self, tmp_path):
        store = _store(record=None)

        _, submit = _run(_extractor(manifest_store=store, tmp_path=tmp_path))

        assert submit.called
        assert '-a1-' in submit.call_args.kwargs['job_name']

    def test_it_is_recorded_as_complete_once_its_output_is_read(self, tmp_path):
        store = _store(record=None)

        _run(_extractor(manifest_store=store, tmp_path=tmp_path))

        assert [r.state for r in store.written] == [COMPLETE]


class TestAJobAnEarlierRunCompleted:

    def test_its_output_is_downloaded_rather_than_invoked_again(self, tmp_path):
        store = _store(record=_record(SUBMITTED))
        bedrock_client = Mock()
        bedrock_client.get_model_invocation_job.return_value = {'status': 'Completed'}

        results, submit = _run(_extractor(manifest_store=store, tmp_path=tmp_path), bedrock_client)

        assert not submit.called, 'the job was paid for once already'
        assert results == _extracted()

    def test_the_partition_is_recorded_as_complete(self, tmp_path):
        store = _store(record=_record(SUBMITTED))
        bedrock_client = Mock()
        bedrock_client.get_model_invocation_job.return_value = {'status': 'Completed'}

        _run(_extractor(manifest_store=store, tmp_path=tmp_path), bedrock_client)

        assert [r.state for r in store.written] == [COMPLETE]
        assert store.written[0].attempt == 1, 'recovering is not another attempt'


class TestAJobAnEarlierBuildSubmitted:
    """A restart goes by what the record holds, not by the names this build would make."""

    def test_a_record_with_the_short_suffix_is_recovered(self, tmp_path):
        old_suffix = '0-1a2b3'
        store = _store(record=replace(
            _record(SUBMITTED),
            job_name=f'extract-topics-20261216-112100-{old_suffix}',
            output_path=f'batch-topics/20261216-112100/{old_suffix}/outputs/',
            input_filename=f'topic-extraction-20261216-112100-batch-{old_suffix}.jsonl',
        ))
        bedrock_client = Mock()
        bedrock_client.get_model_invocation_job.return_value = {'status': 'Completed'}

        results, submit = _run(_extractor(manifest_store=store, tmp_path=tmp_path), bedrock_client)

        assert not submit.called
        assert results == _extracted()


class TestAJobThatDidNotComplete:

    @pytest.mark.parametrize('status', ['Failed', 'Stopped', 'Stopping', 'Expired', 'PartiallyCompleted'])
    def test_the_partition_is_resubmitted_as_its_next_attempt(self, status, tmp_path):
        store = _store(record=_record(SUBMITTED, attempt=1))
        bedrock_client = Mock()
        bedrock_client.get_model_invocation_job.return_value = {'status': status}

        _, submit = _run(_extractor(manifest_store=store, tmp_path=tmp_path), bedrock_client)

        assert submit.called
        assert '-a2-' in submit.call_args.kwargs['job_name']

    def test_a_job_that_cannot_be_described_is_answered_by_its_output(self, tmp_path):
        store = _store(record=_record(SUBMITTED))
        bedrock_client = Mock()
        bedrock_client.get_model_invocation_job.side_effect = RuntimeError('service unavailable')

        results, submit = _run(_extractor(manifest_store=store, tmp_path=tmp_path), bedrock_client)

        assert not submit.called
        assert results == _extracted()
        assert [(r.state, r.attempt) for r in store.written] == [(COMPLETE, 1)]

    def test_a_job_that_cannot_be_described_and_left_no_output_is_resubmitted(self, tmp_path):
        store = _store(record=_record(SUBMITTED))
        bedrock_client = Mock()
        bedrock_client.get_model_invocation_job.side_effect = RuntimeError('service unavailable')
        downloads = iter([RuntimeError('no such folder')])

        def download(*args, **kwargs):
            outcome = next(downloads, None)
            if outcome:
                raise outcome

        with (
            patch(f'{MODULE}.create_and_run_batch_job') as submit,
            patch(f'{MODULE}.download_output_files', side_effect=download),
            patch(f'{MODULE}.process_batch_output_sync', return_value=_extracted()),
        ):
            list(_extractor(manifest_store=store, tmp_path=tmp_path)._process_single_batch(
                0, _nodes(), Mock(), bedrock_client
            ))

        assert submit.called
        assert '-a2-' in submit.call_args.kwargs['job_name']

    def test_a_record_with_no_job_is_resubmitted(self, tmp_path):
        # The run died between writing the record and creating the job.
        store = _store(record=PartitionRecord(
            partition_id='abc', attempt=1, state=SUBMITTED
        ))

        _, submit = _run(_extractor(manifest_store=store, tmp_path=tmp_path))

        assert submit.called
        assert '-a2-' in submit.call_args.kwargs['job_name']


class TestTheRecordGoesDownBeforeTheWait:

    def test_the_job_is_recorded_as_soon_as_it_exists(self, tmp_path):
        # A job nobody recorded is a job a restart pays for a second time, so
        # the record is written from the submission callback rather than after
        # the wait, which is the part that can outlive the process.
        store = _store(record=None)
        extractor = _extractor(manifest_store=store, tmp_path=tmp_path)

        with (
            patch(f'{MODULE}.create_and_run_batch_job') as submit,
            patch(f'{MODULE}.download_output_files'),
            patch(f'{MODULE}.process_batch_output_sync', return_value=_extracted()),
        ):
            submit.side_effect = lambda *a, **kw: kw['on_submitted']('arn:job', kw['job_name'])
            list(extractor._process_single_batch(0, _nodes(), Mock(), Mock()))

        assert [r.state for r in store.written] == [SUBMITTED, COMPLETE]
        assert store.written[0].job_arn == 'arn:job'
        assert store.written[1].job_arn == 'arn:job', 'the completed record keeps the job'


class TestAnOutputThatCannotBeUsed:
    """
    A completed job whose output cannot be read describes none of the
    partition's nodes. Recording it complete would drop those chunks and report
    success, which is the failure the whole feature exists to prevent.
    """

    def _completed_job(self):
        bedrock_client = Mock()
        bedrock_client.get_model_invocation_job.return_value = {'status': 'Completed'}
        return bedrock_client

    def _run_with_output(self, extractor, bedrock_client, results=None, download=None, outputs=None):
        # results: one output for every read. outputs: one per read in order,
        # for a recovery that must fail and a redo that must succeed.
        with (
            patch(f'{MODULE}.create_and_run_batch_job') as submit,
            patch(f'{MODULE}.download_output_files', side_effect=download),
            patch(f'{MODULE}.process_batch_output_sync', **({'side_effect': outputs} if outputs is not None else {'return_value': results or []})),
        ):
            list(extractor._process_single_batch(0, _nodes(), Mock(), bedrock_client))

        return submit

    def test_an_output_that_has_aged_out_is_resubmitted(self, tmp_path):
        store = _store(record=_record(SUBMITTED))
        extractor = _extractor(manifest_store=store, tmp_path=tmp_path)

        # Only the recovery download fails. The one after the resubmission
        # reads a folder the new job just wrote.
        downloads = iter([RuntimeError('no such folder'), None])

        def download(*args, **kwargs):
            outcome = next(downloads, None)
            if isinstance(outcome, Exception):
                raise outcome

        submit = self._run_with_output(
            extractor, self._completed_job(), results=_extracted(), download=download,
        )

        assert submit.called
        assert '-a2-' in submit.call_args.kwargs['job_name']

    @pytest.mark.parametrize('described', [0, 1, 2])
    def test_an_output_short_of_a_node_is_resubmitted(self, described, tmp_path):
        # A node the output does not describe would be extracted as nothing,
        # and a record marked complete means no restart comes back for it.
        store = _store(record=_record(SUBMITTED))
        extractor = _extractor(manifest_store=store, tmp_path=tmp_path)

        submit = self._run_with_output(extractor, self._completed_job(), results=_extracted(described))

        assert submit.called
        assert '-a2-' in submit.call_args.kwargs['job_name']

    def test_an_output_that_repeats_a_record_in_place_of_another_is_resubmitted(self, tmp_path):
        # Three records come back for three nodes, but c1 is not among them.
        store = _store(record=_record(SUBMITTED))
        extractor = _extractor(manifest_store=store, tmp_path=tmp_path)

        submit = self._run_with_output(
            extractor, self._completed_job(),
            outputs=[[('c0', 'x'), ('c0', 'x'), ('c2', 'x')], _extracted()],
        )

        assert submit.called
        assert '-a2-' in submit.call_args.kwargs['job_name']

    def test_an_output_where_every_record_failed_is_resubmitted(self, tmp_path):
        store = _store(record=_record(SUBMITTED))
        extractor = _extractor(manifest_store=store, tmp_path=tmp_path)

        submit = self._run_with_output(
            extractor, self._completed_job(),
            outputs=[BatchJobError('Batch job failed every record'), _extracted()],
        )

        assert submit.called
        assert '-a2-' in submit.call_args.kwargs['job_name']
        extractor.llm.predict.assert_not_called()

    def test_neither_is_recorded_as_complete_before_the_work_is_redone(self, tmp_path):
        store = _store(record=_record(SUBMITTED))
        extractor = _extractor(manifest_store=store, tmp_path=tmp_path)

        self._run_with_output(extractor, self._completed_job(), outputs=[[], _extracted()])

        assert [r.state for r in store.written] == [COMPLETE], 'recorded once, after the redo'
        assert store.written[0].attempt == 2


class TestThePartitionAnExtractorAsksAbout:
    """
    An extractor holding a batch has to name the partition that batch is, or
    it reads and writes some other partition's record.
    """

    def test_it_is_named_from_the_nodes_in_hand(self, tmp_path):
        store = _store(record=None)

        _run(_extractor(manifest_store=store, tmp_path=tmp_path))

        expected = partition_id([n.node_id for n in _nodes()], stage='topic')
        assert store.read.call_args.args[0] == expected
        assert store.written[0].partition_id == expected

    def test_two_stages_dividing_the_same_nodes_name_different_partitions(self, tmp_path):
        topics = _store(record=None)
        propositions = _store(record=None)

        _run(_extractor(manifest_store=topics, tmp_path=tmp_path))
        extractor = _extractor(manifest_store=propositions, tmp_path=tmp_path)
        extractor.description = 'proposition'
        _run(extractor)

        assert topics.read.call_args.args[0] != propositions.read.call_args.args[0]


class TestAJobAnEarlierRunLeftRunning:
    """
    The state a restart is most likely to find right after a crash. The job
    bills to its end whether or not it is resubmitted, so waiting is cheaper,
    and a second submission would also count against the concurrent-job quota.
    """

    def _run_waiting(self, extractor, bedrock_client, wait_outcome=None, results=None):
        with (
            patch(f'{MODULE}.create_and_run_batch_job') as submit,
            patch(f'{MODULE}.wait_for_job_completion', side_effect=wait_outcome) as wait,
            patch(f'{MODULE}.download_output_files'),
            patch(f'{MODULE}.process_batch_output_sync', return_value=results if results is not None else _extracted()),
        ):
            out = list(extractor._process_single_batch(0, _nodes(), Mock(), bedrock_client))
        return out, submit, wait

    @pytest.mark.parametrize('status', ['Submitted', 'Validating', 'Scheduled', 'InProgress'])
    def test_it_is_waited_on_and_its_output_used(self, status, tmp_path):
        store = _store(record=_record(SUBMITTED))
        bedrock_client = Mock()
        bedrock_client.get_model_invocation_job.return_value = {'status': status}

        out, submit, wait = self._run_waiting(_extractor(manifest_store=store, tmp_path=tmp_path), bedrock_client)

        assert wait.call_args.args[1] == 'arn:job', 'waited on the job the record names'
        assert not submit.called, 'the running job is the one paid for'
        assert out == _extracted()
        assert [r.state for r in store.written] == [COMPLETE]

    def test_one_that_ends_badly_is_resubmitted(self, tmp_path):
        store = _store(record=_record(SUBMITTED, attempt=1))
        bedrock_client = Mock()
        bedrock_client.get_model_invocation_job.return_value = {'status': 'InProgress'}

        _, submit, _ = self._run_waiting(
            _extractor(manifest_store=store, tmp_path=tmp_path), bedrock_client,
            wait_outcome=BatchJobError('ended Failed'),
        )

        assert submit.called
        assert '-a2-' in submit.call_args.kwargs['job_name']

    def test_one_that_ends_partially_completed_with_no_message_is_resubmitted(self, tmp_path):
        store = _store(record=_record(SUBMITTED, attempt=1))
        bedrock_client = Mock()
        statuses = iter(['InProgress'])
        bedrock_client.get_model_invocation_job.side_effect = (
            lambda **_: {'status': next(statuses, 'PartiallyCompleted')}
        )

        with patch('graphrag_toolkit.lexical_graph.indexing.utils.batch_inference_utils.time.sleep'):
            _, submit = _run(_extractor(manifest_store=store, tmp_path=tmp_path), bedrock_client)

        assert submit.called
        assert '-a2-' in submit.call_args.kwargs['job_name']


class TestARecoveryDirectoryIsItsOwn:

    def test_a_second_recovery_does_not_read_the_first_ones_files(self, tmp_path):
        store = _store(record=_record(SUBMITTED))
        extractor = _extractor(manifest_store=store, tmp_path=tmp_path)
        bedrock_client = Mock()
        bedrock_client.get_model_invocation_job.return_value = {'status': 'Completed'}
        stale = tmp_path / 'recovered' / store.read.return_value.partition_id / 'stale.jsonl.out'
        stale.parent.mkdir(parents=True)
        stale.write_text('left by an earlier recovery')

        _run(extractor, bedrock_client)

        assert not stale.exists(), 'the directory is cleaned before the download lands'


class TestAFreshJobThatDescribesFewerNodesThanItWasGiven:
    """
    The rule the recovery path applies holds for a job this run submitted: a
    record marked complete means no restart comes back for the nodes the
    output left out, so the record stays as submitted and a restart redoes it.
    """

    def _run_short(self, extractor, described):
        with (
            patch(f'{MODULE}.create_and_run_batch_job'),
            patch(f'{MODULE}.download_output_files'),
            patch(f'{MODULE}.process_batch_output_sync', return_value=_extracted(described)),
        ):
            return list(extractor._process_single_batch(0, _nodes(), Mock(), Mock()))

    def test_the_partition_is_not_recorded_complete(self, tmp_path):
        store = _store(record=None)

        self._run_short(_extractor(manifest_store=store, tmp_path=tmp_path), described=2)

        assert COMPLETE not in [r.state for r in store.written]

    def test_a_repeated_record_does_not_stand_in_for_a_missing_one(self, tmp_path):
        store = _store(record=None)
        extractor = _extractor(manifest_store=store, tmp_path=tmp_path)

        with (
            patch(f'{MODULE}.create_and_run_batch_job'),
            patch(f'{MODULE}.download_output_files'),
            patch(f'{MODULE}.process_batch_output_sync', return_value=[('c0', 'x'), ('c0', 'x'), ('c2', 'x')]),
        ):
            list(extractor._process_single_batch(0, _nodes(), Mock(), Mock()))

        assert COMPLETE not in [r.state for r in store.written]

    def test_what_the_job_did_describe_is_still_used(self, tmp_path):
        # Extraction carries on as it always has; only the record withholds
        # the word complete.
        store = _store(record=None)

        out = self._run_short(_extractor(manifest_store=store, tmp_path=tmp_path), described=2)

        assert out == _extracted(2)

    def test_a_full_output_is_recorded_complete(self, tmp_path):
        store = _store(record=None)

        self._run_short(_extractor(manifest_store=store, tmp_path=tmp_path), described=3)

        assert [r.state for r in store.written][-1] == COMPLETE


class TestTheOutputPrefixARecordPointsAt:
    """
    output_path is handed to S3 as the prefix a recovery lists, and whatever it
    finds there is parsed as this partition's extraction. The record is the
    only place it arrives from, so a prefix outside the run's own output area
    would have a restart read somebody else's output and record it complete.
    The partition is redone instead, which is what every other unusable record
    costs.
    """

    @pytest.mark.parametrize('output_path', [
        'batch-topics/../../elsewhere/outputs/',
        '/batch-topics/20260101-120000/0-ab12e/outputs/',
        '',
        None,
    ])
    def test_one_that_is_not_a_key_under_the_bucket_is_redone(self, output_path, tmp_path):
        store = _store(record=replace(_record(SUBMITTED), output_path=output_path))

        _, submit = _run(_extractor(manifest_store=store, tmp_path=tmp_path))

        assert submit.called
        assert '-a2-' in submit.call_args.kwargs['job_name']

    def test_one_outside_the_configured_key_prefix_is_redone(self, tmp_path):
        store = _store(record=replace(_record(SUBMITTED), output_path='other-collection/outputs/'))

        _, submit = _run(_extractor(manifest_store=store, tmp_path=tmp_path, key_prefix='extraction'))

        assert submit.called
        assert '-a2-' in submit.call_args.kwargs['job_name']

    def test_the_prefix_a_run_of_its_own_wrote_is_used(self, tmp_path):
        store = _store(record=replace(
            _record(SUBMITTED), output_path='extraction/batch-topics/20260101-120000/0-ab12e/outputs/'
        ))

        results, submit = _run(_extractor(manifest_store=store, tmp_path=tmp_path, key_prefix='extraction'))

        assert not submit.called
        assert results == _extracted()


class TestBatchesRunConcurrently:

    @staticmethod
    def _extractor(tmp_path, manifest_store=None):
        return _Extractor(
            batch_config=BatchConfig(
                role_arn='arn:role', region='us-east-1', bucket_name='b',
                max_batch_size=100, max_num_concurrent_batches=2,
            ),
            llm=_llm(),
            prompt_template='{text}',
            batch_inference_dir=str(tmp_path),
            description='topic',
            manifest_store=manifest_store,
        )

    @staticmethod
    def _nodes(num_batches=2):
        return [TextNode(text=f'text {i}', id_=f'c{i}') for i in range(100 * num_batches)]

    @staticmethod
    def _partition(nodes):
        return partition_id([n.node_id for n in nodes], stage='topic')

    @staticmethod
    def _batch(batch_suffix):
        return batch_suffix.split('-')[0]

    def _process(self, tmp_path, submit, manifest_store=None, num_batches=2):
        with (
            patch(f'{MODULE}.GraphRAGConfig'),
            patch(f'{MODULE}.create_and_run_batch_job', side_effect=submit) as create,
            patch(f'{MODULE}.download_output_files'),
            patch(f'{MODULE}.process_batch_output_sync', side_effect=self._echo_inputs),
        ):
            return list(self._extractor(tmp_path, manifest_store)._process_nodes(self._nodes(num_batches))), create

    @staticmethod
    def _echo_inputs(output_dir, input_filename, llm, **kwargs):
        with open(os.path.join(os.path.dirname(output_dir), 'inputs', input_filename)) as f:
            return [(json.loads(line)['recordId'], 'extracted') for line in f]

    def test_two_batches_are_in_flight_together(self, tmp_path):
        """Both jobs must be submitted before either one finishes."""
        both_submitted = threading.Barrier(2, timeout=5)

        nodes, create = self._process(tmp_path, lambda *args, **kwargs: both_submitted.wait())

        assert create.call_count == 2
        assert len(nodes) == 200

    def test_a_restart_reuses_every_recorded_job(self, tmp_path):
        """Both partitions must be recovered from their recorded jobs while the other is in flight."""
        both_downloading = threading.Barrier(2, timeout=5)
        store = Mock(run_id='run-1')
        store.read.side_effect = lambda partition, s3_client: PartitionRecord(
            partition_id=partition, attempt=1, state=SUBMITTED,
            job_arn=f'arn:{partition}', output_path='out/', input_filename=partition,
        )
        bedrock_client = Mock()
        bedrock_client.get_model_invocation_job.return_value = {'status': 'Completed'}

        nodes = self._nodes()
        outputs = {
            self._partition(batch): [(n.node_id, 'extracted') for n in batch]
            for batch in (nodes[:100], nodes[100:])
        }

        with (
            patch(f'{MODULE}.GraphRAGConfig', Mock(bedrock=bedrock_client)),
            patch(f'{MODULE}.create_and_run_batch_job') as submit,
            patch(f'{MODULE}.download_output_files', side_effect=lambda *args: both_downloading.wait()),
            patch(f'{MODULE}.process_batch_output_sync', side_effect=lambda output_dir, name, llm, **kwargs: outputs[name]),
        ):
            extracted = list(self._extractor(tmp_path, store)._process_nodes(nodes))

        assert not submit.called
        assert len(extracted) == 200
        assert sorted((r.args[0].partition_id, r.args[0].state) for r in store.write.call_args_list) == sorted(
            (partition, COMPLETE) for partition in outputs
        )

    def test_a_failed_batch_leaves_the_other_recorded_complete(self, tmp_path):
        """A restart must find the batch that succeeded beside the one that failed."""
        store = Mock(run_id='run-1')
        store.read.return_value = None
        both_submitted = threading.Barrier(2, timeout=5)

        def submit(job_name_prefix, bedrock_client, timestamp, batch_suffix, *args, **kwargs):
            kwargs['on_submitted'](f'arn:{batch_suffix}', kwargs['job_name'])
            both_submitted.wait()
            if self._batch(batch_suffix) == '0':
                raise RuntimeError('job failed')

        with pytest.raises(BatchJobError, match='job failed'):
            self._process(tmp_path, submit, store)

        written = [r.args[0] for r in store.write.call_args_list]
        assert sorted(r.state for r in written) == sorted([SUBMITTED, SUBMITTED, COMPLETE])
        assert [r.partition_id for r in written if r.state == COMPLETE] == [self._partition(self._nodes()[100:])]

    @staticmethod
    def _recording_executor(interrupt_at_submit=None, before_interrupt=None):
        """
        A pool that keeps its futures, and an event set once none of them waits in the queue.
        Batches 0 and 1 run first, so the futures after them are the queued ones. The event
        is also set after five seconds, so a pool that never cancels lets them run.
        """
        futures = []
        released = threading.Event()

        def release_once_queue_empty():
            deadline = time.monotonic() + 5
            while time.monotonic() < deadline and not all(f.running() or f.done() for f in futures[2:]):
                time.sleep(0.01)
            released.set()

        class RecordingExecutor(ThreadPoolExecutor):
            def submit(self, *args, **kwargs):
                if len(futures) == interrupt_at_submit:
                    before_interrupt()
                    raise KeyboardInterrupt
                futures.append(super().submit(*args, **kwargs))
                if len(futures) == 3:
                    threading.Thread(target=release_once_queue_empty, daemon=True).start()
                return futures[-1]

        return released, patch(f'{MODULE}.ThreadPoolExecutor', RecordingExecutor)

    def _blocking_submit(self, released, submitted, waits, both_submitted=None, failing=None):
        """Every batch but the failing one stays in flight until released."""
        def submit(job_name_prefix, bedrock_client, timestamp, batch_suffix, *args, **kwargs):
            batch = self._batch(batch_suffix)
            submitted.append(batch)
            if batch == failing:
                raise RuntimeError('job failed')
            if both_submitted is not None and batch in ('0', '1'):
                both_submitted.wait()
            waits.append(released.wait(timeout=10))

        return submit

    def test_an_interrupt_submits_no_queued_batch(self, tmp_path):
        """Only the jobs already in flight may be submitted when an interrupt arrives."""
        released, recording_executor = self._recording_executor()
        both_submitted = threading.Barrier(3, timeout=5)
        submitted, waits = [], []

        def interrupted_as_completed(futures):
            both_submitted.wait()
            raise KeyboardInterrupt

        with recording_executor, patch(f'{MODULE}.as_completed', interrupted_as_completed), pytest.raises(KeyboardInterrupt):
            self._process(tmp_path, self._blocking_submit(released, submitted, waits, both_submitted), num_batches=6)

        assert sorted(submitted) == ['0', '1']
        assert waits == [True, True]

    def test_an_interrupt_while_submitting_submits_no_queued_batch(self, tmp_path):
        """An interrupt before every batch is queued must cancel the ones that are."""
        both_submitted = threading.Barrier(3, timeout=5)
        released, recording_executor = self._recording_executor(
            interrupt_at_submit=3, before_interrupt=both_submitted.wait
        )
        submitted, waits = [], []

        with recording_executor, pytest.raises(KeyboardInterrupt):
            self._process(tmp_path, self._blocking_submit(released, submitted, waits, both_submitted), num_batches=6)

        assert sorted(submitted) == ['0', '1']
        assert waits == [True, True]

    def test_a_failure_cancels_the_queued_batches_while_an_earlier_one_runs(self, tmp_path):
        """A failed batch must stop the queued batches without waiting for the batches before it."""
        released, recording_executor = self._recording_executor()
        submitted, waits = [], []

        with recording_executor, pytest.raises(BatchJobError, match='job failed'):
            self._process(tmp_path, self._blocking_submit(released, submitted, waits, failing='1'), num_batches=6)

        # The failed batch's thread can start one more before the failure is seen.
        assert len(submitted) <= 3
        assert all(waits)

    @staticmethod
    def _one_fails_one_completes(both_submitted):
        def submit(job_name_prefix, bedrock_client, timestamp, batch_suffix, *args, **kwargs):
            on_submitted = kwargs.get('on_submitted')
            if on_submitted is not None:
                on_submitted(f'arn:{batch_suffix}', kwargs['job_name'])
            both_submitted.wait()
            if batch_suffix.split('-')[0] == '0':
                raise RuntimeError('job failed')

        return submit

    def test_a_failure_without_a_run_id_says_the_completed_jobs_are_lost(self, tmp_path):
        """The error must count the completed batches and say a run_id would have kept them."""
        both_submitted = threading.Barrier(2, timeout=5)

        with pytest.raises(BatchJobError) as raised:
            self._process(tmp_path, self._one_fails_one_completes(both_submitted))

        message = str(raised.value)
        assert 'job failed' in message
        assert '1 of 2 batches in this worker completed' in message
        assert 'run_id' in message

    def test_a_failure_with_a_run_id_does_not_say_jobs_are_lost(self, tmp_path):
        """A run that records its jobs must raise the batch error unchanged."""
        store = Mock(run_id='run-1')
        store.read.return_value = None
        both_submitted = threading.Barrier(2, timeout=5)

        with pytest.raises(BatchJobError) as raised:
            self._process(tmp_path, self._one_fails_one_completes(both_submitted), store)

        assert 'job failed' in str(raised.value)
        assert 'run_id' not in str(raised.value)

    def test_every_failed_batch_is_logged(self, tmp_path, caplog):
        """The log must carry every batch's error, not only the one that is raised."""
        both_submitted = threading.Barrier(2, timeout=5)

        def submit(job_name_prefix, bedrock_client, timestamp, batch_suffix, *args, **kwargs):
            both_submitted.wait()
            raise RuntimeError(f'job {self._batch(batch_suffix)} failed')

        with caplog.at_level(logging.ERROR, logger=MODULE), pytest.raises(BatchJobError):
            self._process(tmp_path, submit)

        logged = [r.getMessage() for r in caplog.records if r.levelno == logging.ERROR]
        assert any('job 0 failed' in m for m in logged)
        assert any('job 1 failed' in m for m in logged)


class TestARecordTheJobFailedIsRedoneOnDemand:
    """
    The extractor's on-demand path must redo a record the batch job failed,
    building the prompt from the node and not from the record's modelInput.
    """

    @staticmethod
    def _on_demand(nodes):
        return [{n.node_id: f'on demand {n.text}'} for n in nodes]

    @staticmethod
    def _write_output(s3_client, bucket, output_path, input_filename, output_dir):
        """The output Bedrock writes when c1 fails: the record echoes a Llama modelInput."""
        model_input = {'prompt': '<|begin_of_text|>...', 'max_gen_len': 100, 'temperature': 0.0}
        with open(os.path.join(output_dir, f'{input_filename}.out'), 'w') as f:
            for node in _nodes():
                record = {'recordId': node.node_id, 'modelInput': model_input}
                if node.node_id == 'c1':
                    record['error'] = {'errorCode': 503, 'errorMessage': 'unavailable', 'retryable': True, 'expired': False}
                else:
                    record['modelOutput'] = {'generation': f'batch {node.node_id}'}
                f.write(json.dumps(record) + '\n')

    def _process_single_batch(self, tmp_path, manifest_store=None, bedrock_client=None, on_demand=None):
        extractor = _extractor(manifest_store, tmp_path)
        extractor.llm.llm.model = 'us.meta.llama3-3-70b-instruct-v1:0'
        with (
            patch(f'{MODULE}.create_and_run_batch_job'),
            patch(f'{MODULE}.download_output_files', side_effect=self._write_output),
            patch.object(_Extractor, '_run_non_batch_extractor', side_effect=on_demand or self._on_demand),
        ):
            return sorted(extractor._process_single_batch(0, _nodes(), Mock(), bedrock_client or Mock()))

    def test_a_fresh_job_redoes_the_failed_record_from_its_node(self, tmp_path):
        """The failed record must be redone from its node's text."""
        results = self._process_single_batch(tmp_path)

        assert results == [('c0', 'batch c0'), ('c1', 'on demand text 1'), ('c2', 'batch c2')]

    def test_a_recovered_job_redoes_the_failed_record_from_its_node(self, tmp_path):
        """A restart reading an earlier job's output must redo its failed record from the node."""
        store = _store(record=_record(SUBMITTED))
        bedrock_client = Mock()
        bedrock_client.get_model_invocation_job.return_value = {'status': 'Completed'}

        results = self._process_single_batch(tmp_path, store, bedrock_client)

        assert results == [('c0', 'batch c0'), ('c1', 'on demand text 1'), ('c2', 'batch c2')]
        assert [r.state for r in store.written] == [COMPLETE]

    def test_an_on_demand_failure_leaves_the_record_empty(self, tmp_path):
        """A failed on-demand retry must leave that record as None and keep the batch."""
        results = self._process_single_batch(tmp_path, on_demand=RuntimeError('throttled'))

        assert results == [('c0', 'batch c0'), ('c1', None), ('c2', 'batch c2')]

    @pytest.mark.parametrize('extraction', [{'topics': []}, []], ids=['no topics', 'no propositions'])
    def test_an_empty_on_demand_extraction_counts_as_a_failure(self, tmp_path, caplog, extraction):
        """An on-demand retry that extracts nothing must leave the record as None and log an error naming it."""
        def on_demand(nodes):
            return [{n.node_id: extraction} for n in nodes]

        with caplog.at_level(logging.ERROR):
            results = self._process_single_batch(tmp_path, on_demand=on_demand)

        assert results == [('c0', 'batch c0'), ('c1', None), ('c2', 'batch c2')]
        assert 'Error processing failed record c1: the on-demand extraction returned nothing' in caplog.text


class TestABatchOutputThatLeavesOutANode:
    """The nodes a batch output does not return are handed back without extracted data."""

    @staticmethod
    def _extract(tmp_path, results_of, num_batches=1):
        extractor = TestBatchesRunConcurrently._extractor(tmp_path)
        nodes = TestBatchesRunConcurrently._nodes(num_batches=num_batches)

        def results(output_dir, input_filename, llm, **kwargs):
            with open(os.path.join(os.path.dirname(output_dir), 'inputs', input_filename)) as f:
                return results_of([json.loads(line)['recordId'] for line in f])

        with (
            patch(f'{MODULE}.GraphRAGConfig'),
            patch(f'{MODULE}.create_and_run_batch_job'),
            patch(f'{MODULE}.download_output_files'),
            patch(f'{MODULE}.process_batch_output_sync', side_effect=results),
        ):
            return nodes, list(extractor._process_nodes(nodes))

    def test_a_node_missing_from_the_output_is_returned_without_extracted_data(self, tmp_path):
        nodes, extracted = self._extract(
            tmp_path, lambda ids: [(i, 'extracted') for i in ids if i != 'c7']
        )

        assert sorted(n.node_id for n in extracted) == sorted(n.node_id for n in nodes)

    def test_a_result_that_repeats_a_record_is_taken_once(self, tmp_path, caplog):
        nodes, extracted = self._extract(
            tmp_path, lambda ids: [(i, 'extracted') for i in ids] + [('c7', 'again')]
        )

        assert sorted(n.node_id for n in extracted) == sorted(n.node_id for n in nodes)
        assert 'Ignoring a repeated result for a node [node_id: c7]' in caplog.text


    def test_omitted_and_repeated_records_over_several_batches_give_each_node_once(self, tmp_path):
        omitted = {'c3', 'c150'}
        repeated = ['c7', 'c120', 'c7']

        def results(ids):
            kept = [(i, f'extracted {i}') for i in ids if i not in omitted]
            return kept + [(i, 'again') for i in repeated if i in ids]

        def update(extractor, node, node_metadata_map):
            node.metadata['extracted'] = node_metadata_map[node.node_id]
            return node

        with patch.object(_Extractor, '_update_node', update):
            nodes, extracted = self._extract(tmp_path, results, num_batches=2)

        assert [n.node_id for n in extracted] == sorted(n.node_id for n in nodes)
        by_id = {n.node_id: n for n in extracted}
        assert all(by_id[i].metadata.get('extracted') == f'extracted {i}' for i in by_id if i not in omitted)
        assert all(by_id[i].metadata.get('extracted') is None for i in omitted)

    def test_a_result_for_a_record_that_was_never_sent_fails_the_job(self, tmp_path):
        with pytest.raises(Exception):
            self._extract(tmp_path, lambda ids: [(i, 'extracted') for i in ids] + [('never-sent', 'x')])


class TestBatchJobsStartedTogetherHaveNamesOfTheirOwn:
    """Jobs that start in the same second share a timestamp and a batch index."""

    def test_the_directory_and_file_names_carry_the_whole_random_id(self, tmp_path):
        suffixes = []

        def submit(job_name_prefix, bedrock_client, timestamp, batch_suffix, *args, **kwargs):
            suffixes.append(batch_suffix)

        def echo(output_dir, input_filename, llm, **kwargs):
            return []

        extractor = TestBatchesRunConcurrently._extractor(tmp_path)

        with (
            patch(f'{MODULE}.GraphRAGConfig'),
            patch(f'{MODULE}.create_and_run_batch_job', side_effect=submit),
            patch(f'{MODULE}.download_output_files'),
            patch(f'{MODULE}.process_batch_output_sync', side_effect=echo),
        ):
            for _ in range(2):
                list(extractor._process_nodes(TestBatchesRunConcurrently._nodes(num_batches=1)))

        assert len(suffixes) == 2 and suffixes[0] != suffixes[1]
        assert all(re.fullmatch(r'0-[0-9a-f]{32}', suffix) for suffix in suffixes)

    def test_a_thousand_jobs_started_at_once_get_names_of_their_own(self, tmp_path):
        from concurrent.futures import ThreadPoolExecutor

        names, suffixes = [], []
        lock = threading.Lock()

        def submit(job_name_prefix, bedrock_client, timestamp, batch_suffix, *args, job_name=None, **kwargs):
            with lock:
                suffixes.append(batch_suffix)
                names.append(job_name)

        store = Mock(run_id='run-1')
        store.read.return_value = None
        extractor = TestBatchesRunConcurrently._extractor(tmp_path, manifest_store=store)
        nodes = [TextNode(text='text', id_='c0')]

        def one_job(_):
            return extractor._process_single_batch(0, list(nodes), Mock(), Mock())

        with (
            patch(f'{MODULE}.GraphRAGConfig'),
            patch(f'{MODULE}.create_and_run_batch_job', side_effect=submit),
            patch(f'{MODULE}.download_output_files'),
            patch(f'{MODULE}.process_batch_output_sync', return_value=[]),
            ThreadPoolExecutor(max_workers=32) as pool,
        ):
            list(pool.map(one_job, range(1000)))

        # The same node in every call is one partition and one attempt, so only the suffix sets the names apart.
        assert len(set(suffixes)) == 1000
        assert len(set(names)) == 1000
        assert all(len(name) <= 63 for name in names)
