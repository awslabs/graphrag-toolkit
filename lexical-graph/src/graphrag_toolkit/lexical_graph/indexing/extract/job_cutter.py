# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

from typing import Iterable, Iterator, List

from llama_index.core.schema import BaseNode

from graphrag_toolkit.lexical_graph.indexing.extract.bucket_filler import BucketFiller
from graphrag_toolkit.lexical_graph.indexing.utils.batch_inference_utils import (
    BEDROCK_MAX_BATCH_SIZE,
    BEDROCK_MIN_BATCH_SIZE,
)


class JobCutter:
    """Cuts a stream of chunks into batch jobs, one at a time, as they fill.

    A job is ``max_batch_size`` chunks, cut off the front whenever at least
    ``max_batch_size + min_batch_size`` are buffered, so what remains is never
    below the Bedrock minimum. :meth:`finish` splits what remains evenly into
    ``min(num_workers, remaining // min_batch_size)`` jobs. A job is therefore
    at most ``max_batch_size + min_batch_size - 1`` chunks, which
    ``split_nodes`` still submits as a single Bedrock job. A run with fewer than
    ``min_batch_size`` chunks in all ends as one small job.

    The cut depends only on the chunks in order, ``max_batch_size`` and
    ``num_workers``. It does not depend on how the chunks were grouped on the
    way in, on timing, or on the host, so a restart cuts the same jobs and
    finds the partitions the first run recorded.
    """

    def __init__(
        self,
        num_workers: int,
        max_batch_size: int,
        min_batch_size: int = BEDROCK_MIN_BATCH_SIZE,
        hard_limit: int = BEDROCK_MAX_BATCH_SIZE
    ):
        if num_workers < 1:
            raise ValueError(f'num_workers must be >= 1 (got {num_workers})')
        if max_batch_size < 1:
            raise ValueError(f'max_batch_size must be >= 1 (got {max_batch_size})')
        if min_batch_size < 1:
            raise ValueError(f'min_batch_size must be >= 1 (got {min_batch_size})')

        self.num_workers = num_workers
        # A job may carry min_batch_size - 1 chunks more than this, and still
        # has to fit in one Bedrock job.
        self.max_batch_size = max(min(max_batch_size, hard_limit - min_batch_size + 1), 1)
        self.min_batch_size = min_batch_size
        self._buffer: List[BaseNode] = []
        self._tail_splitter = BucketFiller(
            num_workers=num_workers,
            max_batch_size=self.max_batch_size,
            min_batch_size=min_batch_size
        )

    def pending(self) -> int:
        """The number of chunks buffered and not yet part of a job."""
        return len(self._buffer)

    def add(self, chunks: Iterable[BaseNode]) -> List[List[BaseNode]]:
        """Buffer chunks and return the jobs that are now complete, in order."""
        self._buffer.extend(chunks)

        jobs = []
        start = 0
        while len(self._buffer) - start >= self.max_batch_size + self.min_batch_size:
            jobs.append(self._buffer[start:start + self.max_batch_size])
            start += self.max_batch_size
        del self._buffer[:start]

        return jobs

    def finish(self) -> List[List[BaseNode]]:
        """Split whatever is buffered into the final jobs. Empty when nothing is."""
        rest, self._buffer = self._buffer, []
        return self._tail_splitter.split(rest)


def cut_jobs(
    chunk_groups: Iterable[Iterable[BaseNode]],
    num_workers: int,
    max_batch_size: int,
    min_batch_size: int = BEDROCK_MIN_BATCH_SIZE
) -> Iterator[List[BaseNode]]:
    """Cut a stream of chunk groups into jobs, taking each group only when the
    jobs cut so far have been consumed."""
    cutter = JobCutter(num_workers, max_batch_size, min_batch_size)

    for group in chunk_groups:
        yield from cutter.add(group)

    yield from cutter.finish()
