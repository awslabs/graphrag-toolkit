# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""
Ids become path segments and S3 key segments, so the characters they may carry
are the same question in both places. These cover the one check both sides call.
"""

import pytest

from llama_index.core.node_parser import NodeParser
from llama_index.core.schema import Document, NodeRelationship, RelatedNodeInfo, TextNode

from graphrag_toolkit.lexical_graph.indexing.extract.id_rewriter import IdRewriter
from graphrag_toolkit.lexical_graph.indexing.id_generator import IdGenerator
from graphrag_toolkit.lexical_graph.indexing.model import SourceDocument
from graphrag_toolkit.lexical_graph.utils.id_validation import validate_id_segment


class TestIdsTheToolkitGenerates:
    """IdGenerator output has to pass, or extraction cannot write anything."""

    @pytest.mark.parametrize('value', [
        'aws::dead:beef',
        'aws::dead:beef:cafe',
        'aws:tenant::dead:beef:cafe',
        'c1',
        'chunk-1_v2.json',
    ])
    def test_a_generated_id_is_accepted(self, value):
        validate_id_segment(value, 'node_id')


class TestIdsThatWouldOpenANewSegment:

    @pytest.mark.parametrize('value', ['a/b', 'a\\b', '/abs', '_markers/x', '../b'])
    def test_an_id_carrying_a_separator_is_rejected(self, value):
        with pytest.raises(ValueError, match='invalid characters'):
            validate_id_segment(value, 'node_id')

    @pytest.mark.parametrize('value', ['.', '..', ' . ', ' .. '])
    def test_an_id_that_names_a_directory_is_rejected(self, value):
        with pytest.raises(ValueError, match='directory'):
            validate_id_segment(value, 'node_id')


class TestIdsAnAllowlistCatchesAndADenylistDoesNot:
    """
    The reason this is an allowlist. Each of these reaches S3 or the filesystem
    as something other than the bytes a separator check was looking for.
    """

    @pytest.mark.parametrize('value', [
        'a%2Fb',
        'a%252Fb',
        'a∕b',
        'a／b',
        'a b',
        'a\x00b',
        'a\nb',
        'a\x7fb',
    ])
    def test_it_is_rejected(self, value):
        with pytest.raises(ValueError, match='invalid characters'):
            validate_id_segment(value, 'node_id')


class TestIdsAUserSupplies:
    """IdRewriter replaces any id that does not already start with 'aws:'."""

    @pytest.fixture
    def rewrite(self):
        rewriter = IdRewriter(id_generator=IdGenerator())
        return lambda value: rewriter([Document(text='some text', id_=value)])[0].id_

    @pytest.mark.parametrize('user_id', [
        'annual report 2024',
        'rapport-été',
        'отчёт/2024',
    ])
    def test_a_user_id_is_rewritten_before_it_is_validated(self, rewrite, user_id):
        validate_id_segment(rewrite(user_id), 'source_id')

    @pytest.mark.parametrize('hand_built_id', [
        'aws:annual report 2024',
        'aws:../../etc/x',
        'aws:docs/handbook',
    ])
    def test_an_unsafe_id_claiming_the_aws_prefix_is_rejected_by_the_rewriter(self, rewrite, hand_built_id):
        with pytest.raises(ValueError, match='invalid characters'):
            rewrite(hand_built_id)

    def test_a_safe_id_claiming_the_aws_prefix_is_kept(self, rewrite):
        assert rewrite('aws:docs:handbook:2024') == 'aws:docs:handbook:2024'

    def test_a_generated_id_survives_a_second_pass(self, rewrite):
        generated = rewrite('annual report 2024')

        assert rewrite(generated) == generated

    def test_an_unsafe_aws_chunk_id_from_the_inner_parser_is_rejected(self):
        """A chunk the inner parser returns with an unsafe aws: id must be rejected."""
        class OneChunk(NodeParser):
            def _parse_nodes(self, nodes, show_progress=False, **kwargs):
                return [TextNode(text='chunk', id_='aws:chunk/1')]

        rewriter = IdRewriter(id_generator=IdGenerator(), inner=OneChunk())

        with pytest.raises(ValueError, match='invalid characters'):
            rewriter([Document(text='some text')])

    def test_a_source_document_with_an_unsafe_aws_ref_node_id_is_rejected(self):
        """A source document whose ref node has an unsafe aws: id must be rejected."""
        rewriter = IdRewriter(id_generator=IdGenerator())
        source_document = SourceDocument(refNode=Document(text='some text', id_='aws:../../x'))

        with pytest.raises(ValueError, match='invalid characters'):
            rewriter.handle_source_docs([source_document])

    @pytest.mark.parametrize('chunk_id', ['user-chunk', 'aws:ok:1'])
    def test_an_unsafe_aws_source_id_on_a_chunk_is_rejected(self, chunk_id):
        """A chunk whose source relationship holds an unsafe aws: id must be rejected."""
        chunk = TextNode(text='chunk', id_=chunk_id)
        chunk.relationships[NodeRelationship.SOURCE] = RelatedNodeInfo(node_id='aws:../../x')
        rewriter = IdRewriter(id_generator=IdGenerator())

        with pytest.raises(ValueError, match='invalid characters'):
            rewriter.handle_source_docs([SourceDocument(nodes=[chunk])])


class TestIdsThatAreNotIds:

    @pytest.mark.parametrize('value', ['', '   ', None])
    def test_an_empty_id_is_rejected(self, value):
        with pytest.raises(ValueError, match='non-empty'):
            validate_id_segment(value, 'node_id')

    def test_the_name_in_the_message_is_the_caller_s(self):
        with pytest.raises(ValueError, match='source_id'):
            validate_id_segment('a/b', 'source_id')
