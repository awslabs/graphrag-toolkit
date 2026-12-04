# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

import os
import subprocess
import sys
import warnings

import pytest

from graphrag_toolkit.lexical_graph.retrieval import retrievers
from graphrag_toolkit.lexical_graph.retrieval.retrievers import (
    TraversalBasedBaseRetriever,
    WeightedTraversalBasedRetriever,
    TraversalBasedRetrieverType,
)
from graphrag_toolkit.lexical_graph.retrieval.retrievers import traversal_based_base_retriever as base_module
from graphrag_toolkit.lexical_graph.retrieval.retrievers import composite_traversal_based_retriever as composite_module


def test_exports_are_the_defining_objects():
    assert TraversalBasedBaseRetriever is base_module.TraversalBasedBaseRetriever
    assert WeightedTraversalBasedRetriever is composite_module.WeightedTraversalBasedRetriever
    assert TraversalBasedRetrieverType is composite_module.TraversalBasedRetrieverType


def test_existing_exports_unchanged():
    assert retrievers.CompositeTraversalBasedRetriever is composite_module.CompositeTraversalBasedRetriever
    assert retrievers.WeightedTraversalBasedRetrieverType is composite_module.WeightedTraversalBasedRetrieverType


def test_user_subclass_can_be_defined_from_public_path():
    class MyRetriever(TraversalBasedBaseRetriever):
        def get_start_node_ids(self, query_bundle):
            return []

        def do_graph_search(self, query_bundle, start_node_ids):
            return []

    assert issubclass(MyRetriever, TraversalBasedBaseRetriever)
    assert not MyRetriever.__abstractmethods__
    weighted = WeightedTraversalBasedRetriever(retriever=MyRetriever, weight=2)
    assert weighted.retriever is MyRetriever
    assert weighted.weight == 2


def test_deprecated_shim_still_works():
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter('always')
        cls = retrievers.SemanticGuidedRetriever
    assert cls.__name__ == 'SemanticGuidedRetriever'
    assert any(issubclass(w.category, DeprecationWarning) for w in caught)
    with pytest.raises(AttributeError):
        retrievers.NoSuchRetriever


def test_fresh_import_has_no_circular_import():
    result = subprocess.run(
        [sys.executable, '-c',
         'from graphrag_toolkit.lexical_graph.retrieval.retrievers import '
         'TraversalBasedBaseRetriever, WeightedTraversalBasedRetriever, TraversalBasedRetrieverType'],
        capture_output=True, text=True, env=os.environ.copy(),
    )
    assert result.returncode == 0, result.stderr
