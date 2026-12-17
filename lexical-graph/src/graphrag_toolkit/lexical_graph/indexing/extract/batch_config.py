# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

from dataclasses import dataclass, field
from typing import Optional, List

SCHEDULING_MODES = ('waves', 'queue')

@dataclass
class BatchConfig:
    """
    Configuration for batch processing settings.

    This class provides a structure for configuring batch processing, including
    AWS settings like role ARN, region, and S3 bucket details, as well as network
    and batch control parameters. It is designed to facilitate batch operations
    by defining a standardized schema for batch-related configurations.

    Attributes:
        role_arn (str): ARN of the IAM role used for batch processing.
        region (str): AWS region where the batch processing will take place.
        bucket_name (str): Name of the S3 bucket used for storing batch-related
            data.
        key_prefix (Optional[str]): Optional prefix for keys in the S3 bucket.
        s3_encryption_key_id (Optional[str]): KMS key ID used for S3 encryption,
            if any.
        subnet_ids (List[str]): List of subnet IDs used for the network
            configuration of the batch processing.
        security_group_ids (List[str]): List of security group IDs applied to the
            batch processing tasks.
        max_batch_size (int): Maximum number of records (chunks) in a single
            batch job. Default is 3000. Smaller jobs run for less of
            Bedrock's default 24-hour job window.
        max_num_concurrent_batches (int): Maximum number of concurrent batches
            allowed. Default is 3.
        auto_tune (bool): When True, enables auto-tuning batch extraction. The
            framework streams and chunks documents incrementally, filling
            num_workers buckets up to max_batch_size chunks each before
            submitting a round of batch jobs (splitting a short round evenly
            across them). Under auto-tuning the user only needs to specify
            num_workers and max_batch_size; batch_size becomes a derived value.
            Default is False (fixed batch_size behavior).
        max_quota_wait_seconds (int): How long to keep retrying the creation
            of a batch job that Bedrock refuses because the quota on
            in-progress and submitted batch inference jobs is full. The
            creation is retried about once a minute until a job slot frees up
            or this time passes. 0 fails on the first refusal. Default is 3600
            (60 minutes).
        scheduling (str): How jobs are scheduled. 'waves' (the default) takes
            a group of documents, runs its jobs on num_workers processes, and
            starts the next group when all have finished. 'queue' cuts jobs
            from the stream of chunks and runs each one on a free slot, with
            no group or round to wait for. A slot is a thread, and there are
            num_workers x max_num_concurrent_batches of them (num_workers
            under auto-tuning). A job passes from each batch extractor to the
            next as soon as it finishes. Documents are then returned in the
            order jobs finish, and the extract timestamp is taken once per
            run. 'queue' applies only when every component after chunking is
            a batch extractor, and otherwise a warning is logged and 'waves'
            is used. A run plan records the value, and a restart under the
            other value is refused. Set 'waves' to go back.
    """
    role_arn:str
    region:str
    bucket_name:str
    key_prefix:Optional[str]=None
    s3_encryption_key_id:Optional[str]=None
    subnet_ids:List[str] = field(default_factory=list)
    security_group_ids:List[str] = field(default_factory=list)
    max_batch_size:int=3000
    max_num_concurrent_batches:int=3
    delete_on_success:bool=True
    auto_tune:bool=False
    max_quota_wait_seconds:int=3600
    scheduling:str='waves'

    def __post_init__(self):
        # Imported lazily to avoid a circular import: batch_inference_utils
        # imports BatchConfig.
        from graphrag_toolkit.lexical_graph.indexing.utils.batch_inference_utils import (
            BEDROCK_MIN_BATCH_SIZE,
            BEDROCK_MAX_BATCH_SIZE,
        )

        if self.max_batch_size < BEDROCK_MIN_BATCH_SIZE:
            raise ValueError(
                f'max_batch_size ({self.max_batch_size}) is smaller than the '
                f'minimum required by Bedrock ({BEDROCK_MIN_BATCH_SIZE})'
            )
        if self.max_batch_size > BEDROCK_MAX_BATCH_SIZE:
            raise ValueError(
                f'max_batch_size ({self.max_batch_size}) is larger than the '
                f'maximum allowed by Bedrock ({BEDROCK_MAX_BATCH_SIZE})'
            )
        if self.scheduling not in SCHEDULING_MODES:
            raise ValueError(
                f'scheduling ({self.scheduling!r}) must be one of {list(SCHEDULING_MODES)}'
            )
        if self.max_quota_wait_seconds < 0:
            raise ValueError(
                f'max_quota_wait_seconds ({self.max_quota_wait_seconds}) '
                f'cannot be negative'
            )