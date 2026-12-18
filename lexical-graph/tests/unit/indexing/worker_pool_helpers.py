# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Transforms for tests that run on a real spawn worker pool.

A spawned worker unpickles the transform by importing its module, so the class
has to live at the top level of an importable module rather than in a test.
"""

import os

from llama_index.core.schema import TransformComponent


class StampWorkerPid(TransformComponent):
    """Records which process ran the job on each node's metadata."""

    def __call__(self, nodes, **kwargs):
        for node in nodes:
            node.metadata['pid'] = os.getpid()
        return nodes
