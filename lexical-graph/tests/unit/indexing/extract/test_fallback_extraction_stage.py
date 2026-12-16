# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

import pytest
from llama_index.core.schema import TextNode

from graphrag_toolkit.lexical_graph.indexing.extract.extraction_stage import ExtractionStage
from graphrag_toolkit.lexical_graph.indexing.extract.stages.custom_extraction_stage import (
    CustomExtractionStage,
)
from graphrag_toolkit.lexical_graph.indexing.extract.stages.fallback_extraction_stage import (
    FallbackExtractionStage,
)
from graphrag_toolkit.lexical_graph.indexing.constants import (
    EXTRACTION_STATUS_KEY,
    EXTRACTION_ERROR_KEY,
    EXTRACTION_STATUS_FAILED,
    EXTRACTION_STATUS_QUARANTINED,
)


def node(text='some text'):
    return TextNode(text=text)


def always_fails(n):
    raise RuntimeError(f'cannot extract {n.text}')


def always_succeeds(tag):
    def extractor_fn(n):
        return {'out': f'{tag}:{n.text}'}
    return extractor_fn


def fails_for(bad_texts, tag):
    def extractor_fn(n):
        if n.text in bad_texts:
            raise RuntimeError(f'{tag} cannot handle {n.text}')
        return {'out': f'{tag}:{n.text}'}
    return extractor_fn


class TestFallbackExtractionStageContract:

    def test_is_extraction_stage(self):
        primary = CustomExtractionStage(extractor_fn=always_fails, output_keys=['out'])
        stage = FallbackExtractionStage(chain=[primary])
        assert isinstance(stage, ExtractionStage)

    def test_requires_at_least_one_stage(self):
        with pytest.raises(ValueError):
            FallbackExtractionStage(chain=[])

    def test_input_keys_union_across_chain_without_duplicates(self):
        """The chain must require every key any stage in it reads, even one an earlier stage in the chain writes."""
        primary = CustomExtractionStage(
            extractor_fn=always_fails, input_keys=['primary_in', 'shared'], output_keys=['out'],
        )
        fallback = CustomExtractionStage(
            extractor_fn=always_succeeds('fb'), input_keys=['shared', 'out'], output_keys=['out'],
        )
        stage = FallbackExtractionStage(chain=[primary, fallback])

        assert stage.input_keys() == ['primary_in', 'shared', 'out']

    @pytest.mark.parametrize('stage_name', ['BatchLLMPropositionStage', 'BatchTopicExtractionStage'])
    def test_a_batch_stage_in_the_chain_is_rejected(self, stage_name):
        """A chain must refuse a batch stage, which the pipeline cannot configure inside a chain."""
        from unittest.mock import MagicMock
        from graphrag_toolkit.lexical_graph.indexing.extract.stages import batch_stages

        batch_stage = getattr(batch_stages, stage_name)(batch_config=MagicMock())
        primary = CustomExtractionStage(extractor_fn=always_fails, output_keys=['out'])
        with pytest.raises(ValueError, match='batch stage'):
            FallbackExtractionStage(chain=[primary, batch_stage])

    def test_output_keys_union_across_chain_without_duplicates(self):
        primary = CustomExtractionStage(extractor_fn=always_fails, output_keys=['out', 'shared'])
        fallback = CustomExtractionStage(extractor_fn=always_succeeds('fb'), output_keys=['shared', 'extra'])
        stage = FallbackExtractionStage(chain=[primary, fallback])

        assert stage.output_keys() == ['out', 'shared', 'extra']

    def test_stage_type_is_fallback(self):
        primary = CustomExtractionStage(extractor_fn=always_fails, output_keys=['out'])
        stage = FallbackExtractionStage(chain=[primary])
        assert stage.stage_type == 'fallback'


class TestFallbackExtractionStageRecovery:

    def test_all_succeed_at_first_stage_never_touches_the_rest_of_the_chain(self):
        calls = []

        def tracking_fallback(n):
            calls.append(n.text)
            return {'out': f'fallback:{n.text}'}

        primary = CustomExtractionStage(extractor_fn=always_succeeds('primary'), output_keys=['out'])
        fallback = CustomExtractionStage(extractor_fn=tracking_fallback, output_keys=['out'])
        stage = FallbackExtractionStage(chain=[primary, fallback])
        transform = stage.as_transform()

        [result] = transform([node('doc-1')])

        assert result.metadata['out'] == 'primary:doc-1'
        assert calls == []

    def test_node_failing_first_stage_is_recovered_by_second_stage(self):
        primary = CustomExtractionStage(extractor_fn=always_fails, output_keys=['out'])
        fallback = CustomExtractionStage(extractor_fn=always_succeeds('default'), output_keys=['out'])
        stage = FallbackExtractionStage(chain=[primary, fallback])
        transform = stage.as_transform()

        [result] = transform([node('doc-1')])

        assert result.metadata['out'] == 'default:doc-1'
        assert result.metadata.get(EXTRACTION_STATUS_KEY) != EXTRACTION_STATUS_FAILED

    def test_node_failing_every_stage_is_quarantined_without_raising(self):
        primary = CustomExtractionStage(extractor_fn=always_fails, output_keys=['out'])
        fallback = CustomExtractionStage(extractor_fn=always_fails, output_keys=['out'])
        stage = FallbackExtractionStage(chain=[primary, fallback])
        transform = stage.as_transform()

        # Must not raise.
        [result] = transform([node('doc-1')])

        assert result.metadata[EXTRACTION_STATUS_KEY] == EXTRACTION_STATUS_QUARANTINED

    def test_a_stage_with_no_status_opinion_is_treated_as_success(self):
        """A plain stage that knows nothing about the status contract (e.g. a
        toolkit-default stage) must still work as a fallback target."""

        class NoStatusTransform:
            def __call__(self, nodes, **kwargs):
                for n in nodes:
                    n.metadata['out'] = f'no-status:{n.text}'
                return nodes

        class NoStatusStage(ExtractionStage):
            def input_keys(self):
                return []

            def output_keys(self):
                return ['out']

            def as_transform(self):
                return NoStatusTransform()

        primary = CustomExtractionStage(extractor_fn=always_fails, output_keys=['out'])
        stage = FallbackExtractionStage(chain=[primary, NoStatusStage()])
        transform = stage.as_transform()

        [result] = transform([node('doc-1')])

        assert result.metadata['out'] == 'no-status:doc-1'
        assert EXTRACTION_STATUS_KEY not in result.metadata
        assert EXTRACTION_ERROR_KEY not in result.metadata

    def test_call_kwargs_reach_every_stage_in_the_chain(self):
        """Keyword arguments passed to the chain must reach each stage it runs."""
        seen = []

        class RecordingTransform:
            def __call__(self, nodes, **kwargs):
                seen.append(kwargs)
                for n in nodes:
                    n.metadata[EXTRACTION_STATUS_KEY] = EXTRACTION_STATUS_FAILED
                return nodes

        class RecordingStage(ExtractionStage):
            def input_keys(self):
                return []

            def output_keys(self):
                return ['out']

            def as_transform(self):
                return RecordingTransform()

        FallbackExtractionStage(chain=[RecordingStage(), RecordingStage()]).as_transform()([node()], show_progress=True)
        assert seen == [{'show_progress': True}, {'show_progress': True}]


class TestFallbackExtractionStagePerDocumentIsolationInABatch:
    """Within one batch call, each document's outcome is independent."""

    def test_mixed_outcomes_resolve_independently_in_a_single_batch_call(self):
        primary = CustomExtractionStage(
            extractor_fn=fails_for({'needs-fallback', 'unrecoverable'}, tag='primary'),
            output_keys=['out'],
        )
        fallback = CustomExtractionStage(
            extractor_fn=fails_for({'unrecoverable'}, tag='fallback'),
            output_keys=['out'],
        )
        stage = FallbackExtractionStage(chain=[primary, fallback])
        transform = stage.as_transform()

        nodes = [node('succeeds-immediately'), node('needs-fallback'), node('unrecoverable')]
        results = transform(nodes)
        by_text = {n.text: n for n in results}

        assert by_text['succeeds-immediately'].metadata['out'] == 'primary:succeeds-immediately'
        assert by_text['needs-fallback'].metadata['out'] == 'fallback:needs-fallback'
        assert by_text['unrecoverable'].metadata[EXTRACTION_STATUS_KEY] == EXTRACTION_STATUS_QUARANTINED

        # The quarantined document must not have corrupted or blocked the others.
        assert by_text['succeeds-immediately'].metadata.get(EXTRACTION_STATUS_KEY) != EXTRACTION_STATUS_QUARANTINED
        assert by_text['needs-fallback'].metadata.get(EXTRACTION_STATUS_KEY) != EXTRACTION_STATUS_QUARANTINED


class TestFallbackExtractionStageComposesWithPipelineBuilder:

    def test_builds_through_pipeline_builder(self):
        from graphrag_toolkit.lexical_graph.indexing.extract.pipeline_builder import PipelineBuilder

        primary = CustomExtractionStage(extractor_fn=always_fails, output_keys=['out'])
        fallback = CustomExtractionStage(extractor_fn=always_succeeds('default'), output_keys=['out'])
        stage = FallbackExtractionStage(chain=[primary, fallback])

        builder = PipelineBuilder()
        builder.add(stage)
        transforms = builder.build()

        assert len(transforms) == 1


class RaisingTransform:
    """A plain TransformComponent-shaped callable that raises like a
    built-in stage (e.g. TopicExtractor) does — it has no opinion about
    EXTRACTION_STATUS_KEY and does not catch anything itself."""

    def __init__(self, bad_texts, tag):
        self.bad_texts = set(bad_texts)
        self.tag = tag
        self.calls = []

    def __call__(self, nodes, **kwargs):
        self.calls.append([n.text for n in nodes])
        for n in self.bad_texts:
            if any(node.text == n for node in nodes):
                raise RuntimeError(f'{self.tag} cannot handle {n}')
        for n in nodes:
            n.metadata['out'] = f'{self.tag}:{n.text}'
        return nodes


class RaisingStage(ExtractionStage):
    """Wraps RaisingTransform as an ExtractionStage, the way a built-in
    stage (LLMTopicExtractionStage, SchemaFilterStage, ...) wraps its own
    TransformComponent: no per-node try/except of its own."""

    def __init__(self, bad_texts, tag):
        self._transform = RaisingTransform(bad_texts, tag)

    def input_keys(self):
        return []

    def output_keys(self):
        return ['out']

    def as_transform(self):
        return self._transform


class TestFallbackExtractionStageIsolatesBuiltinStyleStages:
    """A stage that raises outright (no status-tag convention of its own,
    like every shipped built-in stage) must still be isolated per-node by
    FallbackExtractionStage itself, not just by CustomExtractionStage's
    internal try/except."""

    def test_node_that_crashes_a_builtin_style_stage_is_recovered_by_next_stage(self):
        primary = RaisingStage(bad_texts={'doc-1'}, tag='primary')
        fallback = CustomExtractionStage(extractor_fn=always_succeeds('default'), output_keys=['out'])
        stage = FallbackExtractionStage(chain=[primary, fallback])
        transform = stage.as_transform()

        [result] = transform([node('doc-1')])

        assert result.metadata['out'] == 'default:doc-1'
        assert result.metadata.get(EXTRACTION_STATUS_KEY) != EXTRACTION_STATUS_FAILED

    def test_node_that_crashes_every_builtin_style_stage_is_quarantined_without_raising(self):
        primary = RaisingStage(bad_texts={'doc-1'}, tag='primary')
        fallback = RaisingStage(bad_texts={'doc-1'}, tag='fallback')
        stage = FallbackExtractionStage(chain=[primary, fallback])
        transform = stage.as_transform()

        # Must not raise, even though neither stage catches anything itself.
        [result] = transform([node('doc-1')])

        assert result.metadata[EXTRACTION_STATUS_KEY] == EXTRACTION_STATUS_QUARANTINED

    def test_one_crashing_node_does_not_affect_siblings_in_the_same_batch_call(self):
        primary = RaisingStage(bad_texts={'bad'}, tag='primary')
        stage = FallbackExtractionStage(chain=[primary])
        transform = stage.as_transform()

        results = transform([node('good-1'), node('bad'), node('good-2')])
        by_text = {n.text: n for n in results}

        assert by_text['good-1'].metadata['out'] == 'primary:good-1'
        assert by_text['good-2'].metadata['out'] == 'primary:good-2'
        assert by_text['bad'].metadata[EXTRACTION_STATUS_KEY] == EXTRACTION_STATUS_QUARANTINED

    def test_happy_path_still_calls_the_stage_once_for_the_whole_batch(self):
        """The per-node isolation must not cost batching efficiency when
        nothing fails: a stage that succeeds for every node in a batch is
        still called once with the full batch, not once per node."""
        primary = RaisingStage(bad_texts=set(), tag='primary')
        stage = FallbackExtractionStage(chain=[primary])
        transform = stage.as_transform()

        nodes = [node('a'), node('b'), node('c')]
        transform(nodes)

        assert primary._transform.calls == [['a', 'b', 'c']]

    def test_a_raising_batch_call_retries_node_by_node_to_isolate_the_culprit(self):
        """When the batched call raises, only the actual offending node(s)
        should end up failed/quarantined; nodes that would have succeeded
        in that same batch call must still get their output."""
        primary = RaisingStage(bad_texts={'bad'}, tag='primary')
        stage = FallbackExtractionStage(chain=[primary])
        transform = stage.as_transform()

        results = transform([node('good-1'), node('bad'), node('good-2')])
        by_text = {n.text: n for n in results}

        # First call was the full batch and raised; the retry is per-node.
        assert primary._transform.calls[0] == ['good-1', 'bad', 'good-2']
        assert by_text['good-1'].metadata['out'] == 'primary:good-1'
        assert by_text['good-2'].metadata['out'] == 'primary:good-2'
        assert by_text['bad'].metadata[EXTRACTION_STATUS_KEY] == EXTRACTION_STATUS_QUARANTINED


class FailsAsABatch:
    """Raises when given more than one node, and drops any node whose text is 'skip'."""

    def __call__(self, nodes, **kwargs):
        if len(nodes) > 1:
            raise RuntimeError('batch call failed')
        kept = [n for n in nodes if n.text != 'skip']
        for n in kept:
            n.metadata['out'] = f'per-node:{n.text}'
        return kept


class TestFallbackExtractionTransformBatchRetry:

    def test_a_failed_batch_call_is_logged(self, caplog):
        """The batch exception must be logged before the per-node retry."""
        from graphrag_toolkit.lexical_graph.indexing.extract.stages.fallback_extraction_stage import (
            FallbackExtractionTransform,
        )
        transform = FallbackExtractionTransform(transforms=[FailsAsABatch()])

        with caplog.at_level('WARNING'):
            transform([node('a'), node('b')])

        assert 'batch call failed' in caplog.text

    def test_a_node_the_retry_filters_out_is_not_recorded_as_a_failure(self):
        """A node the per-node retry filters out must not be tagged failed."""
        from graphrag_toolkit.lexical_graph.indexing.extract.stages.fallback_extraction_stage import (
            FallbackExtractionTransform,
        )
        transform = FallbackExtractionTransform(transforms=[FailsAsABatch()])

        result = transform([node('a'), node('skip')])

        assert [n.text for n in result] == ['a']
        assert EXTRACTION_STATUS_KEY not in result[0].metadata

    def test_a_failed_status_the_node_arrives_with_is_kept(self):
        """A node that arrives failed must stay failed."""
        from graphrag_toolkit.lexical_graph.indexing.extract.stages.fallback_extraction_stage import (
            FallbackExtractionTransform,
        )
        arrived = node('a')
        arrived.metadata[EXTRACTION_STATUS_KEY] = EXTRACTION_STATUS_FAILED
        identity = lambda nodes, **kw: nodes
        transform = FallbackExtractionTransform(transforms=[identity, identity])

        [result] = transform([arrived])

        assert result.metadata[EXTRACTION_STATUS_KEY] == EXTRACTION_STATUS_QUARANTINED

    def test_a_failed_status_the_node_arrives_with_is_kept_by_a_custom_stage(self):
        """A node that arrives failed must stay failed when the chain holds a custom stage."""
        arrived = node('a')
        arrived.metadata[EXTRACTION_STATUS_KEY] = EXTRACTION_STATUS_FAILED
        stage = FallbackExtractionStage(chain=[
            CustomExtractionStage(extractor_fn=always_succeeds('fb'), output_keys=['out']),
        ])

        [result] = stage.as_transform()([arrived])

        assert result.metadata[EXTRACTION_STATUS_KEY] == EXTRACTION_STATUS_QUARANTINED


def closure_extractor():
    suffix = '!'
    return lambda n: {'out': n.text + suffix}


class TestFallbackExtractionTransformPickling:

    def test_an_unpicklable_chain_member_raises_when_pickled(self):
        """A chain holding an unpicklable callable must raise on pickling rather than lose its transforms."""
        import pickle
        stage = FallbackExtractionStage(chain=[
            CustomExtractionStage(extractor_fn=closure_extractor(), output_keys=['out']),
        ])
        with pytest.raises(TypeError):
            pickle.dumps(stage.as_transform())


class TestFallbackExtractionTransformOrder:

    def test_nodes_come_back_in_input_order(self):
        """Recovered and quarantined nodes must keep their input positions so a source document stays contiguous."""
        nodes = [node('a1'), node('a2'), node('b1'), node('b2')]
        stage = FallbackExtractionStage(chain=[
            CustomExtractionStage(extractor_fn=fails_for({'a1', 'b2'}, 'first'), output_keys=['out']),
            CustomExtractionStage(extractor_fn=fails_for({'b2'}, 'second'), output_keys=['out']),
        ])
        result = stage.as_transform()(nodes)
        assert [n.text for n in result] == ['a1', 'a2', 'b1', 'b2']


class TestFallbackExtractionStageSchema:

    def test_the_schema_reaches_every_stage_in_the_chain(self):
        """with_schema on a fallback stage must reach the stages it wraps."""
        from graphrag_toolkit.lexical_graph.indexing.extract.extraction_schema import ExtractionSchema, EntityTypeConfig
        from graphrag_toolkit.lexical_graph.indexing.extract.stages.llm_topic_extraction_stage import LLMTopicExtractionStage

        schema = ExtractionSchema(entity_types={'Person': EntityTypeConfig()})
        inner = LLMTopicExtractionStage()
        FallbackExtractionStage(chain=[inner]).with_schema(schema)
        assert inner._schema is schema

    def test_a_strict_schema_still_filters_after_a_chain_that_holds_a_filter(self):
        """A strict schema must add a filter after a fallback chain, because a filter inside the chain only sees failed nodes."""
        from unittest.mock import Mock
        from graphrag_toolkit.lexical_graph.indexing.constants import TOPICS_KEY
        from graphrag_toolkit.lexical_graph.indexing.extract.extraction_schema import ExtractionSchema, EntityTypeConfig
        from graphrag_toolkit.lexical_graph.indexing.extract.stages.schema_filter_stage import SchemaFilterStage
        from graphrag_toolkit.lexical_graph.lexical_graph_index import ExtractionConfig, IndexingConfig, LexicalGraphIndex

        schema = ExtractionSchema(entity_types={'Person': EntityTypeConfig()}, strict=True)
        topics = CustomExtractionStage(extractor_fn=lambda node: {TOPICS_KEY: {}}, output_keys=[TOPICS_KEY])
        chain = FallbackExtractionStage(chain=[SchemaFilterStage(schema=schema)])
        config = ExtractionConfig.from_stages(stages=[topics, chain], schema=schema)
        (_, components) = LexicalGraphIndex._configure_extraction_pipeline(Mock(), IndexingConfig(extraction=config))
        assert [type(c).__name__ for c in components[1:]] == [
            'ClearExtractionStatus', 'CustomExtractionTransform', 'FallbackExtractionTransform', 'SchemaFilter'
        ]


class TestFallbackExtractionStageQuarantine:

    def test_a_node_that_arrives_failed_runs_no_stage(self):
        """A node that arrives failed must be quarantined without being passed to any stage."""
        seen = []

        def record(n):
            seen.append(n.text)
            return {'out': 'x'}

        arrived = node('a')
        arrived.metadata[EXTRACTION_STATUS_KEY] = EXTRACTION_STATUS_FAILED
        stage = FallbackExtractionStage(chain=[CustomExtractionStage(extractor_fn=record, output_keys=['out'])])
        results = stage.as_transform()([arrived, node('b')])
        assert seen == ['b']
        assert [n.metadata.get(EXTRACTION_STATUS_KEY) for n in results] == [EXTRACTION_STATUS_QUARANTINED, None]

    def test_one_warning_reports_the_quarantined_count_and_first_error_type(self, caplog):
        """A run that quarantines nodes must log one warning with the count and the first error type."""
        import logging

        stage = FallbackExtractionStage(chain=[CustomExtractionStage(extractor_fn=fails_for({'a', 'b'}, 'p'), output_keys=['out'])])
        with caplog.at_level(logging.WARNING):
            stage.as_transform()([node('a'), node('b'), node('c')])
        warnings = [r.getMessage() for r in caplog.records if r.levelno == logging.WARNING and 'quarantined' in r.getMessage()]
        assert len(warnings) == 1
        assert '2 of 3' in warnings[0] and 'RuntimeError' in warnings[0]

    def test_a_run_with_no_quarantined_node_logs_no_summary(self, caplog):
        """A run where every node succeeds must not log the quarantine warning."""
        stage = FallbackExtractionStage(chain=[CustomExtractionStage(extractor_fn=always_succeeds('p'), output_keys=['out'])])
        stage.as_transform()([node('a')])
        assert 'quarantined' not in caplog.text

    def test_a_raising_transform_records_a_truncated_error(self):
        """An exception from a wrapped transform must be recorded as its type and a truncated message."""
        document_text = 'confidential ' * 50

        class Raises:
            def __call__(self, nodes, **kwargs):
                raise ValueError(document_text)

        from graphrag_toolkit.lexical_graph.indexing.extract.stages.fallback_extraction_stage import FallbackExtractionTransform
        [result] = FallbackExtractionTransform(transforms=[Raises()])([node('a')])
        error = result.metadata[EXTRACTION_ERROR_KEY]
        assert error.startswith('ValueError: confidential') and len(error) < 150


class TestExtractionStatusKeys:

    def test_the_status_keys_are_namespaced(self):
        """The status keys must use the toolkit's aws::graph:: namespace."""
        assert EXTRACTION_STATUS_KEY.startswith('aws::graph::')
        assert EXTRACTION_ERROR_KEY.startswith('aws::graph::')

    def test_custom_stages_clear_a_status_the_document_carried_in(self):
        """A status key a document brought in its own metadata must be removed before the first stage."""
        from unittest.mock import Mock
        from graphrag_toolkit.lexical_graph.lexical_graph_index import ExtractionConfig, IndexingConfig, LexicalGraphIndex

        stage = CustomExtractionStage(extractor_fn=always_succeeds('p'), output_keys=['out'])
        config = IndexingConfig(chunking=None, extraction=ExtractionConfig.from_stages(stages=[stage]))
        (_, components) = LexicalGraphIndex._configure_extraction_pipeline(Mock(), config)
        doc = node('a')
        doc.metadata[EXTRACTION_STATUS_KEY] = EXTRACTION_STATUS_FAILED
        doc.metadata[EXTRACTION_ERROR_KEY] = 'from the source'
        nodes = [doc]
        for component in components:
            nodes = component(nodes)
        assert EXTRACTION_STATUS_KEY not in nodes[0].metadata and EXTRACTION_ERROR_KEY not in nodes[0].metadata
        assert nodes[0].metadata['out'] == 'p:a'


class TestFallbackExtractionStageArrivingQuarantined:

    def test_a_node_that_arrives_quarantined_runs_no_stage_and_keeps_its_error(self):
        """A node quarantined by an earlier fallback stage must skip this chain and keep its first error."""
        seen = []

        def record(n):
            seen.append(n.text)
            return {'out': 'x'}

        arrived = node('a')
        arrived.metadata[EXTRACTION_STATUS_KEY] = EXTRACTION_STATUS_QUARANTINED
        arrived.metadata[EXTRACTION_ERROR_KEY] = 'RuntimeError: first chain'
        stage = FallbackExtractionStage(chain=[CustomExtractionStage(extractor_fn=record, output_keys=['out'])])
        [result] = stage.as_transform()([arrived])
        assert seen == []
        assert result.metadata[EXTRACTION_STATUS_KEY] == EXTRACTION_STATUS_QUARANTINED
        assert result.metadata[EXTRACTION_ERROR_KEY] == 'RuntimeError: first chain'
