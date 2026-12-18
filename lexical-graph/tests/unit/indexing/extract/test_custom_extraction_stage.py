# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

import pytest
from llama_index.core.schema import TextNode

from graphrag_toolkit.lexical_graph.indexing.extract.extraction_stage import ExtractionStage
from graphrag_toolkit.lexical_graph.indexing.extract.stages.custom_extraction_stage import (
    CustomExtractionStage,
)
from graphrag_toolkit.lexical_graph.indexing.constants import (
    EXTRACTION_STATUS_KEY,
    EXTRACTION_ERROR_KEY,
    EXTRACTION_STATUS_FAILED,
    TOPICS_KEY,
)


def node(text='some text', **metadata):
    return TextNode(text=text, metadata=metadata)


class TestCustomExtractionStageContract:
    """CustomExtractionStage is an ExtractionStage and reports its own keys."""

    def test_is_extraction_stage(self):
        stage = CustomExtractionStage(extractor_fn=lambda n: {}, output_keys=['out'])
        assert isinstance(stage, ExtractionStage)

    def test_input_keys_default_empty(self):
        stage = CustomExtractionStage(extractor_fn=lambda n: {})
        assert stage.input_keys() == []

    def test_input_keys_reflects_what_was_passed(self):
        stage = CustomExtractionStage(extractor_fn=lambda n: {}, input_keys=['in1', 'in2'])
        assert stage.input_keys() == ['in1', 'in2']

    def test_output_keys_reflects_what_was_passed(self):
        stage = CustomExtractionStage(extractor_fn=lambda n: {}, output_keys=['custom_out'])
        assert stage.output_keys() == ['custom_out']

    def test_stage_type_is_custom(self):
        stage = CustomExtractionStage(extractor_fn=lambda n: {})
        assert stage.stage_type == 'custom'


class TestCustomExtractionStageSuccess:
    """A successful extractor_fn result is merged onto the node's metadata."""

    def test_extractor_result_merged_onto_node_metadata(self):
        stage = CustomExtractionStage(
            extractor_fn=lambda n: {'custom_out': f'extracted:{n.text}'},
            output_keys=['custom_out'],
        )
        transform = stage.as_transform()

        [result] = transform([node('hello')])

        assert result.metadata['custom_out'] == 'extracted:hello'

    def test_successful_node_is_not_marked_failed(self):
        stage = CustomExtractionStage(extractor_fn=lambda n: {'out': 1}, output_keys=['out'])
        transform = stage.as_transform()

        [result] = transform([node()])

        assert result.metadata.get(EXTRACTION_STATUS_KEY) != EXTRACTION_STATUS_FAILED

    def test_extractor_fn_receives_the_node(self):
        seen = []
        stage = CustomExtractionStage(extractor_fn=lambda n: seen.append(n) or {}, output_keys=[])
        transform = stage.as_transform()
        n = node('check me')

        transform([n])

        assert seen == [n]


class TestCustomExtractionStageFailureIsolation:
    """A raising extractor_fn is caught per-node: it never aborts the batch.

    This is the guarantee that makes the same stage usable for both a
    single-node "real-time" call and a many-node "batch" call: failure
    isolation is per node regardless of how many nodes are in the list.
    """

    def test_raising_extractor_does_not_propagate(self):
        def boom(n):
            raise ValueError('extractor exploded')

        stage = CustomExtractionStage(extractor_fn=boom, output_keys=['out'])
        transform = stage.as_transform()

        # Must not raise.
        [result] = transform([node()])

        assert result.metadata[EXTRACTION_STATUS_KEY] == EXTRACTION_STATUS_FAILED

    def test_failure_is_recorded_with_error_message(self):
        def boom(n):
            raise ValueError('boom: bad input')

        stage = CustomExtractionStage(extractor_fn=boom, output_keys=['out'])
        transform = stage.as_transform()

        [result] = transform([node()])

        assert 'boom: bad input' in result.metadata[EXTRACTION_ERROR_KEY]

    def test_one_failing_document_does_not_affect_siblings_in_the_same_batch(self):
        """Per-document isolation: one bad document in a batch of many
        must not block or corrupt extraction for the rest."""

        def flaky(n):
            if n.text == 'bad':
                raise RuntimeError('cannot extract this one')
            return {'out': f'ok:{n.text}'}

        stage = CustomExtractionStage(extractor_fn=flaky, output_keys=['out'])
        transform = stage.as_transform()

        nodes = [node('good-1'), node('bad'), node('good-2')]
        results = transform(nodes)

        by_text = {n.text: n for n in results}
        assert by_text['good-1'].metadata['out'] == 'ok:good-1'
        assert by_text['good-2'].metadata['out'] == 'ok:good-2'
        assert by_text['bad'].metadata[EXTRACTION_STATUS_KEY] == EXTRACTION_STATUS_FAILED
        assert 'out' not in by_text['bad'].metadata


class TestCustomExtractionStageComposesWithPipelineBuilder:
    """CustomExtractionStage must slot into the composable pipeline seam from PR #241."""

    def test_builds_through_pipeline_builder(self):
        from graphrag_toolkit.lexical_graph.indexing.extract.pipeline_builder import PipelineBuilder

        stage = CustomExtractionStage(extractor_fn=lambda n: {'out': 1}, output_keys=['out'])
        builder = PipelineBuilder()
        builder.add(stage)

        transforms = builder.build()

        assert len(transforms) == 1

    def test_from_stages_accepts_custom_extraction_stage(self):
        from graphrag_toolkit.lexical_graph.lexical_graph_index import ExtractionConfig

        stage = CustomExtractionStage(extractor_fn=lambda n: {'out': 1}, output_keys=['out'])
        config = ExtractionConfig.from_stages([stage])

        assert config.stages == [stage]


def module_level_extractor(n):
    return {'out': n.text.upper()}


def closure_extractor():
    suffix = '!'
    return lambda n: {'out': n.text + suffix}


class TestCustomExtractionStageCrossesTheWorkerBoundary:
    """Extraction workers receive the transform by pickling; a callable that cannot be pickled must fail loudly."""

    def test_a_module_level_function_survives_pickling(self):
        """A module-level extractor_fn must still work after a pickle round trip."""
        import pickle
        transform = pickle.loads(pickle.dumps(
            CustomExtractionStage(extractor_fn=module_level_extractor, output_keys=['out']).as_transform()
        ))
        [result] = transform([node('abc')])
        assert result.metadata['out'] == 'ABC'

    def test_an_unpicklable_function_raises_when_pickled(self):
        """A closure extractor_fn must raise on pickling rather than be dropped from the transform."""
        import pickle
        transform = CustomExtractionStage(extractor_fn=closure_extractor()).as_transform()
        with pytest.raises(TypeError, match='extractor_fn'):
            pickle.dumps(transform)

    def test_a_two_worker_pipeline_raises_for_an_unpicklable_function(self):
        """run_pipeline with worker processes must raise instead of writing nothing."""
        from llama_index.core.ingestion import IngestionPipeline
        from graphrag_toolkit.lexical_graph.indexing.utils.pipeline_utils import run_pipeline

        pipeline = IngestionPipeline(
            transformations=[CustomExtractionStage(extractor_fn=closure_extractor()).as_transform()],
            disable_cache=True,
        )
        with pytest.raises(TypeError, match='extractor_fn'):
            list(run_pipeline(pipeline, [[node('a')], [node('b')]], num_workers=2))


class TestCustomExtractionStageChecksTheResult:

    def run(self, extractor_fn, output_keys=('out',)):
        stage = CustomExtractionStage(extractor_fn=extractor_fn, output_keys=list(output_keys), name='MyNER')
        [result] = stage.as_transform()([node()])
        return result

    def test_a_non_dict_result_fails_the_node_naming_the_stage(self):
        """A result that is not a dict must fail the node with an error that names the stage."""
        result = self.run(lambda n: ['out'])
        assert result.metadata[EXTRACTION_STATUS_KEY] == EXTRACTION_STATUS_FAILED
        assert 'MyNER' in result.metadata[EXTRACTION_ERROR_KEY]

    def test_a_key_outside_output_keys_fails_the_node_and_writes_nothing(self):
        """A result key not in output_keys must fail the node and leave its metadata unchanged."""
        result = self.run(lambda n: {'out': 'x', 'source': 'overwritten'})
        assert result.metadata[EXTRACTION_STATUS_KEY] == EXTRACTION_STATUS_FAILED
        assert '1 key(s) not in output_keys' in result.metadata[EXTRACTION_ERROR_KEY]
        assert 'out' not in result.metadata and 'source' not in result.metadata

    def test_a_result_within_output_keys_is_written(self):
        """A dict result whose keys are all in output_keys must be written to the node."""
        assert self.run(lambda n: {'out': 'x'}).metadata['out'] == 'x'

    def test_malformed_topics_fail_only_their_own_node(self):
        """A topics value that is not a valid topic collection must fail its node and leave the other nodes written."""
        def extractor_fn(n):
            return {TOPICS_KEY: 'not topics' if n.text == 'bad' else {'topics': []}}

        stage = CustomExtractionStage(extractor_fn=extractor_fn, output_keys=[TOPICS_KEY], name='MyNER')
        bad, good = stage.as_transform()([node('bad'), node('good')])
        assert bad.metadata[EXTRACTION_STATUS_KEY] == EXTRACTION_STATUS_FAILED
        assert TOPICS_KEY not in bad.metadata
        assert good.metadata[TOPICS_KEY] == {'topics': []}
        assert EXTRACTION_STATUS_KEY not in good.metadata

    def test_a_topic_collection_object_is_written_as_a_dict(self):
        """A TopicCollection returned in place of a dict must be written to the node as a dict."""
        from graphrag_toolkit.lexical_graph.indexing.model import TopicCollection

        result = self.run(lambda n: {TOPICS_KEY: TopicCollection(topics=[])}, output_keys=[TOPICS_KEY])
        assert result.metadata[TOPICS_KEY] == {'topics': []}


class TestCustomExtractionStageErrorText:

    def test_the_error_keeps_the_type_and_a_truncated_message(self):
        """The recorded error must name the exception type and keep only the start of its message."""
        document_text = 'confidential ' * 50

        def boom(n):
            raise ValueError(document_text)

        [result] = CustomExtractionStage(extractor_fn=boom, output_keys=['out']).as_transform()([node()])
        error = result.metadata[EXTRACTION_ERROR_KEY]
        assert error.startswith('ValueError: confidential')
        assert len(error) < 150

    def test_the_log_line_keeps_only_the_truncated_message(self, caplog):
        """The error log line must not carry the full exception message."""
        document_text = 'confidential ' * 50

        def boom(n):
            raise ValueError(document_text)

        CustomExtractionStage(extractor_fn=boom, output_keys=['out']).as_transform()([node()])
        assert document_text not in caplog.text
        assert 'ValueError' in caplog.text


class TestCustomExtractionStageContractErrorIsKeptWhole:

    def test_the_result_error_is_a_value_error(self):
        """ExtractorResultError must be a ValueError, so callers catching ValueError still catch it."""
        from graphrag_toolkit.lexical_graph.indexing.extract.stages.extraction_status import ExtractorResultError
        assert issubclass(ExtractorResultError, ValueError)

    def test_the_undeclared_keys_error_keeps_the_declared_keys_and_omits_the_undeclared(self):
        """The error must list every declared key in full and must not name an undeclared key, which can carry document text."""
        declared = ['entities_from_the_in_house_ner_service', 'languages_detected_in_the_document']
        document_text = 'Acme Corp confidential merger terms ' * 5
        stage = CustomExtractionStage(extractor_fn=lambda n: {document_text: 1}, output_keys=declared, name='MyNER')
        [result] = stage.as_transform()([node()])
        error = result.metadata[EXTRACTION_ERROR_KEY]
        assert all(f"'{k}'" in error for k in declared)
        assert 'Acme Corp' not in error
