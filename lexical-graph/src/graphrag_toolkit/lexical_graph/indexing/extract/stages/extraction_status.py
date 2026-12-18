# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

from typing import Sequence

from llama_index.core.schema import BaseNode, TransformComponent

from graphrag_toolkit.lexical_graph.indexing.constants import (
    EXTRACTION_ERROR_KEY,
    EXTRACTION_STATUS_KEY,
)

ERROR_MESSAGE_LIMIT = 80


class ExtractorResultError(ValueError):
    """An extractor returned a result the stage cannot write. Its message carries no document text."""


def error_text(e: Exception) -> str:
    """The exception type and the start of its message, for logs and node metadata.

    The message is cut short because an extractor's exception can quote document text.
    """
    message = str(e)
    if len(message) > ERROR_MESSAGE_LIMIT and not isinstance(e, ExtractorResultError):
        message = message[:ERROR_MESSAGE_LIMIT] + '...'
    return f'{type(e).__name__}: {message}'


class ClearExtractionStatus(TransformComponent):
    """Removes the extraction status keys a document brought in its own metadata."""

    def __call__(self, nodes: Sequence[BaseNode], **kwargs) -> Sequence[BaseNode]:
        for node in nodes:
            node.metadata.pop(EXTRACTION_STATUS_KEY, None)
            node.metadata.pop(EXTRACTION_ERROR_KEY, None)
        return nodes
