# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Local files named after a generated id, whose colons Windows does not allow.

The `windows` cases run on every platform by patching the platform flag. On
Windows itself, the unpatched case proves that the names can be created.
"""

import os
from unittest.mock import Mock

import pytest
from llama_index.core.schema import Document, TextNode, TransformComponent

from graphrag_toolkit.lexical_graph.indexing import NodeHandler
from graphrag_toolkit.lexical_graph.indexing.build.checkpoint import CheckpointFilter, CheckpointWriter
from graphrag_toolkit.lexical_graph.indexing.extract.batch_config import BatchConfig
from graphrag_toolkit.lexical_graph.indexing.extract.batch_extractor_base import BatchExtractorBase
from graphrag_toolkit.lexical_graph.indexing.extract.file_system_tap import FileSystemTap
from graphrag_toolkit.lexical_graph.indexing.model import SourceDocument
from graphrag_toolkit.lexical_graph.tenant_id import TenantId
from graphrag_toolkit.lexical_graph.utils import LLMCache, id_validation

NODE_ID = 'aws::1a2b3c4d:5e6f:0a1b2c3d'
WINDOWS_NAME = 'aws__1a2b3c4d_5e6f_0a1b2c3d'


@pytest.fixture(params=['this platform', 'windows'])
def expected_name(request, monkeypatch):
    if request.param == 'windows':
        monkeypatch.setattr(id_validation, '_IS_WINDOWS', True)
        return WINDOWS_NAME
    return WINDOWS_NAME if os.name == 'nt' else NODE_ID


class _PassThrough(NodeHandler):
    def accept(self, nodes, **kwargs):
        yield from nodes


class _Extractor(BatchExtractorBase):
    @classmethod
    def class_name(cls) -> str:
        return '_Extractor'

    def _get_json(self, node, llm, inference_parameters):
        return {}

    def _run_non_batch_extractor(self, nodes):
        return [{node.node_id: 'extracted'} for node in nodes]

    def _update_node(self, node, node_metadata_map):
        node.metadata['result'] = node_metadata_map[node.node_id]
        return node


def test_checkpoint_is_written_and_found_again(tmp_path, expected_name):
    writer = CheckpointWriter(checkpoint_name='cp', checkpoint_dir=str(tmp_path), inner=_PassThrough())
    checkpoint_filter = CheckpointFilter(
        checkpoint_name='cp', checkpoint_dir=str(tmp_path),
        inner=Mock(spec=TransformComponent), tenant_id=TenantId()
    )
    assert checkpoint_filter.checkpoint_does_not_exist(NODE_ID)

    list(writer.accept([TextNode(text='text', id_=NODE_ID)]))

    assert os.listdir(tmp_path) == [expected_name]
    assert not checkpoint_filter.checkpoint_does_not_exist(NODE_ID)


def test_batch_extractor_reads_back_the_node_it_saved(tmp_path, expected_name):
    llm = Mock(spec=LLMCache)
    extractor = _Extractor(
        batch_config=BatchConfig(role_arn='arn:role', region='us-east-1', bucket_name='b'),
        llm=llm,
        prompt_template='{text}',
        batch_inference_dir=str(tmp_path),
        description='topic',
    )
    node = TextNode(text='text', id_=NODE_ID)

    assert os.path.basename(extractor._save_node_in_temp_dir(node, str(tmp_path))) == f'{expected_name}.json'

    # Fewer nodes than the Bedrock minimum, so this makes no AWS call.
    [result] = extractor._process_nodes([node])

    assert result.node_id == NODE_ID
    assert result.metadata['result'] == 'extracted'


def test_file_system_tap_writes_sources_and_chunks(tmp_path, expected_name):
    tap = FileSystemTap(subdirectory_name='run', output_dir=str(tmp_path))
    doc = SourceDocument(
        refNode=Document(text='source', doc_id=NODE_ID),
        nodes=[TextNode(text='chunk', id_=NODE_ID)],
    )

    tap.handle_input_docs([doc])
    tap.handle_output_doc(doc)

    assert os.listdir(tap.raw_sources_dir) == [expected_name]
    assert os.listdir(tap.sources_dir) == [f'{expected_name}.json']
    assert os.listdir(tap.chunks_dir) == [f'{expected_name}.json']
