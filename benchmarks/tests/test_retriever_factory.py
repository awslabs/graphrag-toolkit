# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""
Property-based tests for the retriever_factory module.
"""

from unittest.mock import patch, MagicMock

from hypothesis import given, settings
from hypothesis.strategies import sampled_from

from benchmarks.utils.retriever_factory import (
    create_query_engine,
    _SUB_RETRIEVER_MAP,
    _SUB_RETRIEVER_PROCESSOR_ARGS,
)
from graphrag_toolkit.lexical_graph.retrieval.retrievers import (
    TopicBasedSearch,
    EntityBasedSearch,
    ChunkBasedSearch,
    EntityNetworkSearch,
    ChunkBasedSemanticSearch,
)
from graphrag_toolkit.lexical_graph.retrieval.retrievers.composite_traversal_based_retriever import (
    WeightedTraversalBasedRetriever,
)


# The sub-retriever IDs that should produce a CompositeTraversalBasedRetriever
# with a single retriever of the corresponding type
SUB_RETRIEVER_IDS = ['topic_based', 'entity_based', 'chunk_based', 'entity_network', 'chunk_based_semantic']

# Expected mapping from ID to search class
EXPECTED_CLASS_MAP = {
    'topic_based': TopicBasedSearch,
    'entity_based': EntityBasedSearch,
    'chunk_based': ChunkBasedSearch,
    'entity_network': EntityNetworkSearch,
    'chunk_based_semantic': ChunkBasedSemanticSearch,
}


class TestSubRetrieverFactoryCorrectnessProperty:
    """
    Sub-retriever factory correctness

    For any sub-retriever identifier in {topic_based, entity_based, chunk_based,
    entity_network, chunk_based_semantic}, the factory SHALL create a
    CompositeTraversalBasedRetriever with exactly one retriever of the corresponding
    type, weight 1.0, and ProcessorArgs with reranker='tfidf', vss_top_k=10,
    max_search_results=10, max_statements=200, derive_subqueries=False.
    """

    @settings(max_examples=100)
    @given(retriever_id=sampled_from(SUB_RETRIEVER_IDS))
    def test_sub_retriever_factory_creates_correct_configuration(self, retriever_id):
        """
        For each sub-retriever ID, verify the factory calls for_traversal_based_search
        with exactly one retriever of the corresponding type, weight 1.0, and correct
        ProcessorArgs (reranker='tfidf', vss_top_k=10, max_search_results=10,
        max_statements=200, derive_subqueries=False).
        """
        mock_graph_store = MagicMock()
        mock_vector_store = MagicMock()
        mock_query_engine = MagicMock()

        with patch(
            'benchmarks.utils.retriever_factory.LexicalGraphQueryEngine.for_traversal_based_search',
            return_value=mock_query_engine,
        ) as mock_for_traversal:
            result = create_query_engine(
                retriever_id=retriever_id,
                graph_store=mock_graph_store,
                vector_store=mock_vector_store,
            )

            # Verify for_traversal_based_search was called exactly once
            mock_for_traversal.assert_called_once()

            # Get the call arguments
            call_args = mock_for_traversal.call_args

            # Verify graph_store and vector_store are passed as positional args
            assert call_args[0][0] is mock_graph_store, (
                f"Expected graph_store as first positional arg for '{retriever_id}'"
            )
            assert call_args[0][1] is mock_vector_store, (
                f"Expected vector_store as second positional arg for '{retriever_id}'"
            )

            # Verify retrievers kwarg contains exactly one WeightedTraversalBasedRetriever
            retrievers = call_args[1]['retrievers']
            assert len(retrievers) == 1, (
                f"Expected exactly 1 retriever for '{retriever_id}', got {len(retrievers)}"
            )

            weighted_retriever = retrievers[0]
            assert isinstance(weighted_retriever, WeightedTraversalBasedRetriever), (
                f"Expected WeightedTraversalBasedRetriever for '{retriever_id}', "
                f"got {type(weighted_retriever)}"
            )

            # Verify the retriever class matches the expected type
            expected_class = EXPECTED_CLASS_MAP[retriever_id]
            assert weighted_retriever.retriever is expected_class, (
                f"Expected retriever class {expected_class.__name__} for '{retriever_id}', "
                f"got {weighted_retriever.retriever}"
            )

            # Verify weight is 1.0
            assert weighted_retriever.weight == 1.0, (
                f"Expected weight 1.0 for '{retriever_id}', got {weighted_retriever.weight}"
            )

            # Verify ProcessorArgs kwargs are passed correctly
            call_kwargs = call_args[1]
            assert call_kwargs.get('reranker') == 'tfidf', (
                f"Expected reranker='tfidf' for '{retriever_id}', "
                f"got reranker='{call_kwargs.get('reranker')}'"
            )
            assert call_kwargs.get('vss_top_k') == 10, (
                f"Expected vss_top_k=10 for '{retriever_id}', "
                f"got vss_top_k={call_kwargs.get('vss_top_k')}"
            )
            assert call_kwargs.get('max_search_results') == 10, (
                f"Expected max_search_results=10 for '{retriever_id}', "
                f"got max_search_results={call_kwargs.get('max_search_results')}"
            )
            assert call_kwargs.get('max_statements') == 200, (
                f"Expected max_statements=200 for '{retriever_id}', "
                f"got max_statements={call_kwargs.get('max_statements')}"
            )
            assert call_kwargs.get('derive_subqueries') is False, (
                f"Expected derive_subqueries=False for '{retriever_id}', "
                f"got derive_subqueries={call_kwargs.get('derive_subqueries')}"
            )

        # Verify the returned engine is the one from for_traversal_based_search
        assert result is mock_query_engine


import pytest
from hypothesis import given, settings, assume
from hypothesis.strategies import text

from benchmarks.utils.retriever_factory import (
    VALID_RETRIEVER_IDS,
)


class TestRetrieverIDValidationProperty:
    """
    Retriever ID validation

    For any string that is not a member of the valid retriever identifier set,
    the factory SHALL raise a ValueError whose message contains the invalid
    identifier and lists all valid identifiers.
    """

    @settings(max_examples=100)
    @given(invalid_id=text(min_size=1))
    def test_invalid_retriever_id_raises_value_error(self, invalid_id):
        """
        For any string not in VALID_RETRIEVER_IDS, verify ValueError is raised
        with message containing the invalid ID and listing all valid IDs.
        """
        assume(invalid_id not in VALID_RETRIEVER_IDS)

        mock_graph_store = MagicMock()
        mock_vector_store = MagicMock()

        with pytest.raises(ValueError) as exc_info:
            create_query_engine(
                retriever_id=invalid_id,
                graph_store=mock_graph_store,
                vector_store=mock_vector_store,
            )

        error_message = str(exc_info.value)

        # Verify the error message contains the invalid identifier
        assert invalid_id in error_message, (
            f"Error message should contain the invalid ID '{invalid_id}', "
            f"but got: {error_message}"
        )

        # Verify the error message lists all valid identifiers
        for valid_id in VALID_RETRIEVER_IDS:
            assert valid_id in error_message, (
                f"Error message should list valid ID '{valid_id}', "
                f"but got: {error_message}"
            )


# ---------------------------------------------------------------------------
# custom:<module>:<attr> retriever ids
# ---------------------------------------------------------------------------

import json
import re
import sys
import types
from pathlib import Path
from typing import List

from llama_index.core.base.base_retriever import BaseRetriever
from llama_index.core.schema import NodeWithScore, QueryBundle, TextNode

from benchmarks.utils.retriever_factory import (
    get_retriever_config,
    is_custom_retriever_id,
)
from graphrag_toolkit.lexical_graph.retrieval.model import SearchResultCollection
from graphrag_toolkit.lexical_graph.retrieval.retrievers import (
    ExternalRetrieverAdapter,
    TraversalBasedBaseRetriever,
)

_README = Path(__file__).resolve().parents[1] / 'README.md'


class _TraversalStub(TraversalBasedBaseRetriever):
    """A real traversal retriever subclass; never run, only referenced by the factory."""

    def get_start_node_ids(self, query_bundle: QueryBundle) -> List[str]:
        return []

    def do_graph_search(self, query_bundle, start_node_ids) -> SearchResultCollection:
        return SearchResultCollection(results=[])


class _TraversalWithConfig(_TraversalStub):
    @classmethod
    def get_config(cls):
        return {'depth': 3, 'name': 'mine'}


class _TraversalBadConfig(_TraversalStub):
    @classmethod
    def get_config(cls):
        raise RuntimeError('boom')


class _TraversalNonJsonConfig(_TraversalStub):
    @classmethod
    def get_config(cls):
        return {'when': object()}


class _TraversalListConfig(_TraversalStub):
    @classmethod
    def get_config(cls):
        return ['not', 'a', 'dict']


class _TraversalMethodConfig(_TraversalStub):
    # a plain method, not a classmethod: calling it on the class fails
    def get_config(self):
        return {'depth': 3}


class _PlainRetriever(BaseRetriever):
    def _retrieve(self, query_bundle: QueryBundle) -> List[NodeWithScore]:
        return [NodeWithScore(node=TextNode(text='hello'), score=1.0)]


class _NotARetriever:
    """Has retrieve() but is not a llama-index BaseRetriever."""

    def retrieve(self, query):
        return []


class _ConfiguredAdapter(ExternalRetrieverAdapter):
    def get_config(self):
        return {'wrapped': 'plain'}


_ADAPTER = ExternalRetrieverAdapter(_PlainRetriever())


@pytest.fixture
def custom_modules():
    """Registers in-memory modules in sys.modules; removes them afterwards."""
    added = []

    def add(name, **attrs):
        module = types.ModuleType(name)
        for key, value in attrs.items():
            setattr(module, key, value)
        sys.modules[name] = module
        added.append(name)
        return module

    add(
        'bench_custom_mod',
        Cls=_TraversalStub,
        WithConfig=_TraversalWithConfig,
        BadConfig=_TraversalBadConfig,
        NonJsonConfig=_TraversalNonJsonConfig,
        ListConfig=_TraversalListConfig,
        MethodConfig=_TraversalMethodConfig,
        adapter=_ADAPTER,
        configured=_ConfiguredAdapter(_PlainRetriever()),
        plain_class=_PlainRetriever,
        plain_instance=_PlainRetriever(),
        not_a_retriever=_NotARetriever(),
        a_function=lambda: None,
        an_int=5,
    )
    add('bench_custom_pkg')
    add('bench_custom_pkg.sub', Cls=_TraversalStub)
    yield
    for name in added:
        sys.modules.pop(name, None)


def _engine_call(retriever_id, **kwargs):
    with patch(
        'benchmarks.utils.retriever_factory.LexicalGraphQueryEngine.for_traversal_based_search',
        return_value=MagicMock(),
    ) as mock_for_traversal:
        create_query_engine(retriever_id, MagicMock(), MagicMock(), **kwargs)
    mock_for_traversal.assert_called_once()
    return mock_for_traversal.call_args


class TestCustomIdForms:
    def test_is_custom_retriever_id(self):
        assert is_custom_retriever_id('custom:m:C')
        assert not is_custom_retriever_id('topic_based')
        assert not is_custom_retriever_id('')

    @pytest.mark.parametrize('retriever_id', [
        'custom:bench_custom_mod:Cls',
        'custom:bench_custom_mod.Cls',
    ])
    def test_both_forms_resolve_to_the_same_class(self, custom_modules, retriever_id):
        entry = _engine_call(retriever_id)[1]['retrievers'][0]
        assert entry.retriever is _TraversalStub
        config = get_retriever_config(retriever_id)['hyperparameters']
        assert (config['module'], config['attribute']) == ('bench_custom_mod', 'Cls')

    @pytest.mark.parametrize('retriever_id', [
        'custom:bench_custom_pkg.sub:Cls',
        'custom:bench_custom_pkg.sub.Cls',
    ])
    def test_dotted_module_splits_at_the_right_place(self, custom_modules, retriever_id):
        config = get_retriever_config(retriever_id)['hyperparameters']
        assert (config['module'], config['attribute']) == ('bench_custom_pkg.sub', 'Cls')

    def test_built_in_id_is_unchanged(self, custom_modules):
        call = _engine_call('chunk_based')
        entry = call[1]['retrievers'][0]
        assert isinstance(entry, WeightedTraversalBasedRetriever)
        assert entry.retriever is ChunkBasedSearch and entry.weight == 1.0
        for key, value in _SUB_RETRIEVER_PROCESSOR_ARGS.items():
            assert call[1][key] == value
        assert get_retriever_config('chunk_based') == {
            'retriever_id': 'chunk_based',
            'response_llm': 'us.anthropic.claude-sonnet-4-6',
            'hyperparameters': dict(_SUB_RETRIEVER_PROCESSOR_ARGS),
        }
        assert get_retriever_config('traversal')['hyperparameters'] == {}


class TestCustomEngine:
    def test_class_is_wrapped_with_weight_one_and_shared_processor_args(self, custom_modules):
        call = _engine_call('custom:bench_custom_mod:Cls')
        retrievers = call[1]['retrievers']
        assert len(retrievers) == 1
        entry = retrievers[0]
        assert isinstance(entry, WeightedTraversalBasedRetriever)
        assert entry.retriever is _TraversalStub
        assert entry.weight == 1.0
        for key, value in _SUB_RETRIEVER_PROCESSOR_ARGS.items():
            assert call[1][key] == value

    def test_instance_is_passed_as_is(self, custom_modules):
        retrievers = _engine_call('custom:bench_custom_mod:adapter')[1]['retrievers']
        assert retrievers == [_ADAPTER]
        assert retrievers[0] is _ADAPTER

    def test_any_base_retriever_instance_is_accepted(self, custom_modules):
        retrievers = _engine_call('custom:bench_custom_mod:plain_instance')[1]['retrievers']
        assert retrievers[0] is sys.modules['bench_custom_mod'].plain_instance

    def test_instance_gets_the_same_processor_args(self, custom_modules):
        call = _engine_call('custom:bench_custom_mod:adapter')
        for key, value in _SUB_RETRIEVER_PROCESSOR_ARGS.items():
            assert call[1][key] == value

    def test_llm_is_passed_on(self, custom_modules):
        llm = object()
        assert _engine_call('custom:bench_custom_mod:Cls', llm=llm)[1]['llm'] is llm

    def test_stores_are_passed_positionally(self, custom_modules):
        graph_store, vector_store = MagicMock(), MagicMock()
        with patch(
            'benchmarks.utils.retriever_factory.LexicalGraphQueryEngine.for_traversal_based_search',
        ) as mock_for_traversal:
            create_query_engine('custom:bench_custom_mod:Cls', graph_store, vector_store)
        assert mock_for_traversal.call_args[0] == (graph_store, vector_store)

    def test_adapter_instance_retrieves(self, custom_modules):
        nodes = _ADAPTER.retrieve(QueryBundle('anything'))
        assert len(nodes) == 1 and 'hello' in nodes[0].node.text


class TestCustomBadIds:
    @pytest.mark.parametrize('retriever_id', [
        'custom:',
        'custom:bench_custom_mod',
        'custom::Cls',
        'custom:.Cls',
        'custom:bench_custom_mod.',
        'custom:bench_custom_mod:',
        'custom:.relative:Cls',
        'custom:..relative.Cls',
        'custom:bench custom_mod:Cls',
        'custom:bench_custom_mod:C ls',
        'custom: bench_custom_mod:Cls',
        'custom:bench_custom_mod:Cls ',
        'custom:bench_custom_mod:Cls\n',
        'custom:bench_custom_mod:Cls.Inner',
        'custom:bench-custom:Cls',
        'custom:1bad:Cls',
        'custom:a..b:Cls',
    ])
    def test_malformed_id_raises_value_error_naming_the_id(self, custom_modules, retriever_id):
        for call in (
            lambda: create_query_engine(retriever_id, MagicMock(), MagicMock()),
            lambda: get_retriever_config(retriever_id),
        ):
            with pytest.raises(ValueError) as exc_info:
                call()
            assert retriever_id in str(exc_info.value)
            assert 'custom:<module>:<attr>' in str(exc_info.value)

    def test_missing_attribute(self, custom_modules):
        with pytest.raises(ValueError, match="no attribute 'Nope'.*custom:bench_custom_mod:Nope"):
            get_retriever_config('custom:bench_custom_mod:Nope')

    def test_module_not_found(self, custom_modules):
        with pytest.raises(ValueError, match='custom:no_such_module_xyz:Cls') as exc_info:
            get_retriever_config('custom:no_such_module_xyz:Cls')
        assert isinstance(exc_info.value.__cause__, ImportError)

    def test_module_that_fails_to_import(self, custom_modules, tmp_path, monkeypatch):
        (tmp_path / 'bench_custom_broken.py').write_text('raise RuntimeError("bad module")\n')
        monkeypatch.syspath_prepend(str(tmp_path))
        with pytest.raises(ValueError, match='custom:bench_custom_broken:Cls') as exc_info:
            get_retriever_config('custom:bench_custom_broken:Cls')
        assert isinstance(exc_info.value.__cause__, RuntimeError)

    @pytest.mark.parametrize('attr', ['a_function', 'an_int', 'not_a_retriever'])
    def test_unaccepted_object(self, custom_modules, attr):
        retriever_id = f'custom:bench_custom_mod:{attr}'
        with pytest.raises(TypeError) as exc_info:
            create_query_engine(retriever_id, MagicMock(), MagicMock())
        assert retriever_id in str(exc_info.value)

    def test_plain_retriever_class_hints_at_the_adapter(self, custom_modules):
        with pytest.raises(TypeError, match='ExternalRetrieverAdapter') as exc_info:
            create_query_engine('custom:bench_custom_mod:plain_class', MagicMock(), MagicMock())
        assert 'custom:bench_custom_mod:plain_class' in str(exc_info.value)

    def test_object_with_retrieve_hints_at_the_adapter(self, custom_modules):
        with pytest.raises(TypeError, match='ExternalRetrieverAdapter'):
            get_retriever_config('custom:bench_custom_mod:not_a_retriever')

    def test_an_int_does_not_hint_at_the_adapter(self, custom_modules):
        with pytest.raises(TypeError) as exc_info:
            get_retriever_config('custom:bench_custom_mod:an_int')
        assert 'ExternalRetrieverAdapter' not in str(exc_info.value)


class TestCustomConfig:
    def test_class_config(self, custom_modules):
        with patch(
            'benchmarks.utils.retriever_factory.LexicalGraphQueryEngine.for_traversal_based_search',
        ) as mock_for_traversal:
            config = get_retriever_config('custom:bench_custom_mod:Cls', response_llm='some-model')
        mock_for_traversal.assert_not_called()
        assert config['retriever_id'] == 'custom:bench_custom_mod:Cls'
        assert config['response_llm'] == 'some-model'
        hyper = config['hyperparameters']
        assert hyper['module'] == 'bench_custom_mod'
        assert hyper['attribute'] == 'Cls'
        assert hyper['kind'] == 'class'
        assert hyper['weight'] == 1.0
        for key, value in _SUB_RETRIEVER_PROCESSOR_ARGS.items():
            assert hyper[key] == value
        assert 'custom' not in hyper
        json.dumps(config)

    def test_instance_config(self, custom_modules):
        hyper = get_retriever_config('custom:bench_custom_mod:adapter')['hyperparameters']
        assert hyper['kind'] == 'instance'
        assert hyper['weight'] is None
        assert 'custom' not in hyper

    def test_get_config_dict_is_recorded_for_a_class(self, custom_modules):
        config = get_retriever_config('custom:bench_custom_mod:WithConfig')
        assert config['hyperparameters']['custom'] == {'depth': 3, 'name': 'mine'}
        json.dumps(config)

    def test_get_config_dict_is_recorded_for_an_instance(self, custom_modules):
        config = get_retriever_config('custom:bench_custom_mod:configured')
        assert config['hyperparameters']['custom'] == {'wrapped': 'plain'}
        json.dumps(config)

    def test_get_config_that_raises_fails_loudly(self, custom_modules):
        with pytest.raises(ValueError, match='custom:bench_custom_mod:BadConfig') as exc_info:
            get_retriever_config('custom:bench_custom_mod:BadConfig')
        assert isinstance(exc_info.value.__cause__, RuntimeError)

    def test_get_config_with_non_json_data_fails_loudly(self, custom_modules):
        with pytest.raises(ValueError, match='custom:bench_custom_mod:NonJsonConfig'):
            get_retriever_config('custom:bench_custom_mod:NonJsonConfig')

    def test_get_config_with_nan_fails_loudly(self, custom_modules):
        with patch.object(_TraversalWithConfig, 'get_config', return_value={'score': float('nan')}):
            with pytest.raises(ValueError, match='custom:bench_custom_mod:WithConfig'):
                get_retriever_config('custom:bench_custom_mod:WithConfig')

    def test_get_config_that_is_not_a_dict_fails_loudly(self, custom_modules):
        with pytest.raises(ValueError, match='must return a dict'):
            get_retriever_config('custom:bench_custom_mod:ListConfig')

    @pytest.mark.parametrize('attr', ['BadConfig', 'NonJsonConfig', 'ListConfig', 'MethodConfig'])
    def test_broken_get_config_fails_when_the_engine_is_built(self, custom_modules, attr):
        retriever_id = f'custom:bench_custom_mod:{attr}'
        with pytest.raises(ValueError, match=f"get_config\\(\\) of retriever '{retriever_id}'"):
            create_query_engine(retriever_id, MagicMock(), MagicMock())

    def test_plain_method_get_config_error_says_how_to_fix_it(self, custom_modules):
        with pytest.raises(ValueError, match='classmethod'):
            create_query_engine('custom:bench_custom_mod:MethodConfig', MagicMock(), MagicMock())

    def test_good_get_config_is_called_once_per_resolve(self, custom_modules):
        with patch.object(_TraversalWithConfig, 'get_config', return_value={'depth': 3}) as spy:
            config = get_retriever_config('custom:bench_custom_mod:WithConfig')
        assert spy.call_count == 1
        assert config['hyperparameters']['custom'] == {'depth': 3}


def _readme_modules():
    text = _README.read_text()
    return re.findall(r'<!-- runnable: (\w+) -->\n```python\n(.*?)```', text, flags=re.DOTALL)


class TestReadmeExamples:
    """The examples in benchmarks/README.md are run here, so they cannot drift."""

    @pytest.fixture
    def readme_modules(self):
        names = []
        for name, source in _readme_modules():
            module = types.ModuleType(name)
            exec(compile(source, f'<README:{name}>', 'exec'), module.__dict__)
            sys.modules[name] = module
            names.append(name)
        yield names
        for name in names:
            sys.modules.pop(name, None)

    def test_readme_has_both_examples(self):
        assert [name for name, _ in _readme_modules()] == ['my_retrievers', 'my_adapters']

    def test_class_example(self, readme_modules):
        retriever_id = 'custom:my_retrievers:LongTopicsSearch'
        entry = _engine_call(retriever_id)[1]['retrievers'][0]
        assert isinstance(entry, WeightedTraversalBasedRetriever) and entry.weight == 1.0
        config = get_retriever_config(retriever_id)
        assert config['hyperparameters']['kind'] == 'class'
        assert config['hyperparameters']['custom'] == {'min_length': 20}
        json.dumps(config)

    def test_adapter_example(self, readme_modules):
        retriever_id = 'custom:my_adapters:retriever'
        retrievers = _engine_call(retriever_id)[1]['retrievers']
        assert retrievers == [sys.modules['my_adapters'].retriever]
        assert get_retriever_config(retriever_id)['hyperparameters']['kind'] == 'instance'
        nodes = sys.modules['my_adapters'].retriever.retrieve(QueryBundle('refunds'))
        assert 'Refunds are paid' in nodes[0].node.text

    def test_example_ids_in_the_readme_are_the_ones_tested(self):
        text = _README.read_text()
        assert 'BENCHMARK_RETRIEVER=custom:my_retrievers:LongTopicsSearch' in text
        assert 'BENCHMARK_RETRIEVER=custom:my_adapters:retriever' in text


class TestNonCustomIdsStillRejected:
    @settings(max_examples=100)
    @given(invalid_id=text(min_size=1))
    def test_invalid_id_without_custom_prefix_raises_as_before(self, invalid_id):
        assume(invalid_id not in VALID_RETRIEVER_IDS)
        assume(not invalid_id.startswith('custom:'))
        for call in (
            lambda: create_query_engine(invalid_id, MagicMock(), MagicMock()),
            lambda: get_retriever_config(invalid_id),
        ):
            with pytest.raises(ValueError) as exc_info:
                call()
            message = str(exc_info.value)
            assert invalid_id in message
            for valid_id in VALID_RETRIEVER_IDS:
                assert valid_id in message
