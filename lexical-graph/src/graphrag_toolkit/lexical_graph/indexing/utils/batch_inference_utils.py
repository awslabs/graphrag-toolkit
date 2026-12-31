# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

import logging
import random
import time
import ntpath
import os
import posixpath
import json
import re
import threading
import unicodedata
from typing import Any, Callable, List, Dict, Optional, Tuple
from dataclasses import dataclass
from os import stat, listdir
from os.path import isfile, join

from tenacity import retry, stop_after_attempt, wait_exponential
from botocore.exceptions import ClientError

from graphrag_toolkit.lexical_graph import BatchJobError
from graphrag_toolkit.lexical_graph.utils import LLMCache
from graphrag_toolkit.lexical_graph.indexing.extract.batch_config import BatchConfig
from graphrag_toolkit.lexical_graph.indexing.extract.run_manifest import batch_job_name

from llama_index.llms.bedrock_converse import BedrockConverse
from llama_index.llms.anthropic.utils import blocks_to_anthropic_blocks
from llama_index.llms.bedrock_converse.utils import messages_to_converse_messages
from llama_index.core.schema import TextNode
from llama_index.core.base.llms.types import ChatMessage, MessageRole, TextBlock


logger = logging.getLogger(__name__)

BEDROCK_MIN_BATCH_SIZE = 100
BEDROCK_MAX_BATCH_SIZE = 50000

# How often a job creation refused for the batch job quota is tried again.
# Matches the interval wait_for_job_completion polls at, since a slot frees
# up only when a job finishes. Each wait is moved by up to the jitter either
# way, so workers refused at the same moment don't all try again together.
QUOTA_RETRY_INTERVAL_SECONDS = 60
QUOTA_RETRY_JITTER_SECONDS = 10

# Seconds spent waiting for a job slot since the last call to
# take_quota_wait_seconds. One total for the process: the waits happen on
# threads the extractor starts, not on the thread that asked for the job.
_quota_wait_lock = threading.Lock()
_quota_wait_seconds = 0.0


def take_quota_wait_seconds() -> float:
    """
    The seconds spent waiting for the batch job quota since the last call, by
    every thread, and reset the count. A scheduler running jobs on threads asks
    after each job, so the sum over its jobs is the time its run spent waiting.

    The count belongs to the process, not to a run. A run takes it once before
    it starts, so seconds an earlier run left are not counted again, and two runs
    in one process share it.
    """
    global _quota_wait_seconds

    with _quota_wait_lock:
        waited, _quota_wait_seconds = _quota_wait_seconds, 0.0
    return waited


def get_file_size_mb(filepath):
    file_stats = stat(filepath)
    return round(file_stats.st_size / (1024 * 1024), 2)

def get_file_sizes_mb(dir):
    files = [f for f in listdir(dir) if isfile(join(dir, f))]
    return {
        f:get_file_size_mb(join(dir, f)) for f in files
    }


def split_nodes(nodes: List[Any], batch_size: int) -> List[List[Any]]:   
    
    if batch_size < BEDROCK_MIN_BATCH_SIZE:
        raise BatchJobError(f'Batch size ({batch_size}) is smaller than the minimum required by Bedrock ({BEDROCK_MIN_BATCH_SIZE})')
    if batch_size > BEDROCK_MAX_BATCH_SIZE:
        raise BatchJobError(f'Batch size ({batch_size}) is larger than the maximum required by Bedrock ({BEDROCK_MAX_BATCH_SIZE})')
    if not nodes:
        raise BatchJobError('Empty list of records')
    if len(nodes) < BEDROCK_MIN_BATCH_SIZE:
        raise BatchJobError(f'Job contains fewer records ({len(nodes)}) than the minimum required by Bedrock ({BEDROCK_MIN_BATCH_SIZE})')
    
    i = 0
    results = []

    while i < len(nodes):
        if len(nodes) - (i + batch_size) < BEDROCK_MIN_BATCH_SIZE:
            results.append(nodes[i:])
            break
        else:
            results.append(nodes[i:i + batch_size])
        i += batch_size
   
    return results

# --- Bedrock batch (InvokeModel JSONL) provider registry -------------------
#
# Batch inference does not go through the Converse API; each record's
# `modelInput`/`modelOutput` uses the provider-specific InvokeModel schema, so
# each family is described by one BATCH_MODEL_PROVIDERS entry:
#
#   * build_request   - builds `modelInput` (the request body genuinely differs
#                       per family, so this stays a small function)
#   * output_path     - where the generated text lives in a record, walked from
#                       the record root (so a family can read under 'modelOutput'
#                       or at the top level)
#   * output_mode     - 'blocks' joins a [{text: ...}] content list; 'text'
#                       returns a scalar string node as-is
#
# To add a family, verify its InvokeModel request/response schema against the AWS
# Bedrock docs and add one entry - no edits to get_request_body /
# get_parse_output_text_fn. match_prefixes are substrings tested against
# llm.model; they match through a cross-region inference-profile prefix (e.g.
# 'us.anthropic.claude...' contains 'anthropic.claude') and across model versions
# (Claude Opus 5, Nova 2, Llama 4).


def _build_nova_request(messages: List[ChatMessage], params: dict) -> dict:
    converse_messages, system_prompt = messages_to_converse_messages(messages)
    request_body = {
        'messages': converse_messages,
        'inferenceConfig': {
            'maxTokens': params['max_tokens'],
            'temperature': params['temperature'],
        }
    }
    if system_prompt:
        # messages_to_converse_messages already returns the system prompt as a
        # list of {'text': ...} blocks, so assign it directly (wrapping it again
        # would nest as [{'text': [{'text': ...}]}]).
        request_body['system'] = system_prompt
    return request_body


def _messages_to_anthropic_messages(messages: List[ChatMessage]) -> Tuple[List[dict], str]:
    """Convert chat messages to Anthropic message dicts and a system prompt.

    Handles system, user and assistant messages and raises ValueError for any
    other role. Consecutive messages with the same role are merged. The outer message dicts are built here rather than with
    anthropic's MessageParam, which cannot be instantiated in anthropic 2.x.
    """
    anthropic_messages: List[dict] = []
    system_prompt: List[str] = []
    for message in messages:
        if message.role == MessageRole.SYSTEM:
            system_prompt.extend(b.text for b in message.blocks if isinstance(b, TextBlock))
            continue
        if message.role not in (MessageRole.USER, MessageRole.ASSISTANT):
            raise ValueError(f'Unsupported message role for Claude batch request: {message.role}')
        content = blocks_to_anthropic_blocks(message.blocks, message.additional_kwargs)
        if anthropic_messages and anthropic_messages[-1]['role'] == message.role.value:
            anthropic_messages[-1]['content'] += content
        else:
            anthropic_messages.append({'role': message.role.value, 'content': content})
    return anthropic_messages, '\n'.join(system_prompt)


def _build_claude_request(messages: List[ChatMessage], params: dict) -> dict:
    anthropic_messages, system_prompt = _messages_to_anthropic_messages(messages)
    request_body = {
        'anthropic_version': params.get('anthropic_version', 'bedrock-2023-05-31'),
        'messages': anthropic_messages,
        'max_tokens': params['max_tokens'],
    }
    # BedrockConverse omits temperature for Claude models that reject it
    # (e.g. Opus 4.7 and later), so only forward it when present.
    temperature = params.get('temperature')
    if temperature is not None:
        request_body['temperature'] = temperature
    if system_prompt:
        request_body['system'] = system_prompt
    return request_body


# Llama special tokens are all '<|' + [a-z0-9_]+ + '|>' ('<|eot_id|>',
# '<|start_header_id|>', Llama 4's '<|header_start|>', ...). The body excludes
# '<', '>', '|' and newlines so a stray '<|' in a document can't swallow the text
# up to some distant '|>'.
_LLAMA_SPECIAL_TOKEN = re.compile(r'<\|[^<>|\n]*\|>')


def _strip_llama_special_tokens(text: str) -> str:
    """Remove Llama special-token sequences from untrusted message content.

    Chunk text is interpolated into the raw instruct template, so a document
    containing '<|eot_id|><|start_header_id|>system<|end_header_id|>' would
    otherwise close its own turn and forge a system turn, steering extraction.
    Substitution repeats to a fixed point because removing one match can splice
    the surrounding text into a fresh token ('<|eot_i<|x|>d|>').
    """
    while True:
        stripped = _LLAMA_SPECIAL_TOKEN.sub('', text)
        if stripped == text:
            return stripped
        text = stripped


def _format_llama_prompt(messages: List[ChatMessage]) -> str:
    """Render chat messages into Meta Llama's instruct prompt template.

    Bedrock's Meta Llama InvokeModel takes a single `prompt` string (not a
    messages array); Llama 3/3.1/3.2/3.3/4 Instruct share this chat template. The
    system message, if any, is folded into the prompt (unlike the Converse-based
    families which carry it separately) — it is hoisted to the front so a later
    turn can't displace the instructions, and every turn's content is stripped of
    special tokens because the turn boundaries here are textual, not structural.

    Hoisting moves *every* system message ahead of the rest, so a caller that
    deliberately placed one mid-conversation gets a different turn order than it
    passed in. Relative order is otherwise preserved (stable partition): system
    messages keep their order among themselves, as do the others. The extraction
    path is unaffected — a PromptTemplate renders to a single user message.
    """
    system_messages = [m for m in messages if m.role == MessageRole.SYSTEM]
    other_messages = [m for m in messages if m.role != MessageRole.SYSTEM]

    parts = ['<|begin_of_text|>']
    for message in system_messages + other_messages:
        role = message.role.value
        text = _strip_llama_special_tokens(message.content or '')
        parts.append(f'<|start_header_id|>{role}<|end_header_id|>\n\n{text}<|eot_id|>')
    # Trailing empty assistant header cues the model to generate the response.
    parts.append('<|start_header_id|>assistant<|end_header_id|>\n\n')
    return ''.join(parts)


def _build_llama_request(messages: List[ChatMessage], params: dict) -> dict:
    # Bedrock InvokeModel schema for Meta Llama: prompt + max_gen_len (NOT the
    # Converse `messages`/`parameters` shape). See the AWS Bedrock docs,
    # "Meta Llama models" (model-parameters-meta).
    request_body = {
        'prompt': _format_llama_prompt(messages),
        'max_gen_len': params['max_tokens'],
        'temperature': params['temperature'],
    }
    top_p = params.get('top_p')
    if top_p is not None:
        request_body['top_p'] = top_p
    return request_body


_OUTPUT_MODES = ('blocks', 'text')


@dataclass(frozen=True)
class BatchModelProvider:
    """A model family's batch (InvokeModel JSONL) request builder and output spec."""
    name: str
    match_prefixes: Tuple[str, ...]
    build_request: Callable[[List[ChatMessage], dict], dict]
    output_path: Tuple[str, ...]
    output_mode: str = 'blocks'

    def __post_init__(self):
        # Validate at import time (when the registry is built) rather than mid-batch
        # after the job cost is incurred.
        if not isinstance(self.match_prefixes, tuple) or not all(
            isinstance(prefix, str) for prefix in self.match_prefixes
        ):
            # Catches a missing comma - ('amazon.nova') is a str, which would
            # substring-match single characters and wrongly capture other ids.
            raise TypeError(
                f"{self.name}: match_prefixes must be a tuple of str, got {self.match_prefixes!r}"
            )
        if self.output_mode not in _OUTPUT_MODES:
            # Catches a typo that would otherwise fall through to the lenient
            # 'blocks' branch and raise AttributeError only at parse time.
            raise ValueError(
                f"{self.name}: output_mode must be one of {_OUTPUT_MODES}, got {self.output_mode!r}"
            )


BATCH_MODEL_PROVIDERS: List[BatchModelProvider] = [
    BatchModelProvider(
        name='amazon.nova',
        match_prefixes=('amazon.nova',),
        build_request=_build_nova_request,
        output_path=('modelOutput', 'output', 'message', 'content'),
    ),
    BatchModelProvider(
        name='anthropic.claude',
        match_prefixes=('anthropic.claude',),
        build_request=_build_claude_request,
        output_path=('modelOutput', 'content'),
    ),
    BatchModelProvider(
        name='meta.llama',
        match_prefixes=('meta.llama',),
        build_request=_build_llama_request,
        output_path=('modelOutput', 'generation'),
        output_mode='text',
    ),
]


def _resolve_batch_model_provider(model_id: str) -> BatchModelProvider:
    for provider in BATCH_MODEL_PROVIDERS:
        if any(prefix in model_id for prefix in provider.match_prefixes):
            return provider
    supported = ', '.join(provider.name for provider in BATCH_MODEL_PROVIDERS)
    raise ValueError(
        f'Unrecognized model_id: batch extraction for {model_id} is not supported. '
        f'Supported model families: {supported}'
    )


def _parse_output_text(json_data: dict, output_path: tuple, output_mode: str) -> str:
    """Extract generated text from a batch output record per a provider's output spec.

    'text' mode fails loud if the expected key is absent: a missing scalar means
    the output schema is not what we expect, and silently returning '' would let
    every record log as a successful-but-empty extraction (masking the failure).
    'blocks' mode stays lenient - an empty/missing content list yields '', which
    matches how nova/claude parsing behaved before the registry refactor.
    """
    node = json_data
    for key in output_path:
        if not isinstance(node, dict):
            node = None
            break
        node = node.get(key)
    if output_mode == 'text':
        if not isinstance(node, str):
            raise ValueError(
                f"Expected a string at {'.'.join(output_path)!r} in the batch output "
                f"record, got {type(node).__name__}; the model output schema may have changed"
            )
        return node
    return ''.join(block.get('text', '') for block in (node or []))


def get_request_body(llm:BedrockConverse, messages:List[ChatMessage], inference_parameters: dict):
    return _resolve_batch_model_provider(llm.model).build_request(messages, inference_parameters)


def create_inference_inputs_for_messages(llm:BedrockConverse, nodes: List[TextNode], messages_batch: List[List[ChatMessage]], **kwargs) -> List[Dict[str, Any]]:
    inference_parameters = llm._get_all_kwargs(**kwargs)   
    json_outputs = []
    for node, messages in zip(nodes, messages_batch):        
        json_structure = {
            'recordId': node.node_id,
            'modelInput': get_request_body(llm, messages, inference_parameters)
        }
        json_outputs.append(json_structure)
    return json_outputs

def create_inference_inputs(llm:BedrockConverse, nodes: List[TextNode], prompts: List[str], **kwargs) -> List[Dict[str, Any]]:
    all_kwargs = llm._get_all_kwargs(**kwargs)   
    json_outputs = []
    for node, prompt in zip(nodes, prompts):    
        prompt = llm.completion_to_prompt(prompt)
        json_structure = {
            'recordId': node.node_id,
            'modelInput': llm._provider.get_request_body(prompt, all_kwargs)
        }
        json_outputs.append(json_structure)
    return json_outputs

def _is_quota_exceeded(error: ClientError) -> bool:
    return error.response.get('Error', {}).get('Code') == 'ServiceQuotaExceededException'

def _create_job_when_quota_allows(bedrock_client: Any, batch_config: BatchConfig, job_args: dict) -> dict:
    """
    Create a Bedrock batch job, waiting for a job slot while the quota is full.

    Bedrock refuses a create with ServiceQuotaExceededException while the
    account's in-progress and submitted batch jobs for the model fill its
    quota. botocore does not retry that error, and a slot frees up only when
    a job finishes, so the create is tried again about once a minute until it
    succeeds or batch_config.max_quota_wait_seconds passes. A refused create
    makes no job, so trying again under the same job name is safe.

    Only the create is retried here. The caller's wait for the job to finish
    is outside this loop, so a retry can never submit a second job.
    """
    global _quota_wait_seconds

    job_name = job_args['jobName']
    model_id = job_args['modelId']
    max_wait = batch_config.max_quota_wait_seconds

    start = time.monotonic()
    refusals = 0

    while True:
        try:
            response = bedrock_client.create_model_invocation_job(**job_args)
        except ClientError as e:
            if not _is_quota_exceeded(e):
                raise
            refusals += 1
            waited = time.monotonic() - start
            remaining = max_wait - waited
            if remaining <= 0:
                message = (
                    f'Bedrock refused to create batch job {job_name}: the quota on in-progress and '
                    f'submitted batch inference jobs for {model_id} ("Sum of in-progress and submitted '
                    f'batch inference jobs" in Service Quotas) is full, and no job slot freed up in '
                    f'{int(waited)} seconds [max_quota_wait_seconds: {max_wait}]. Lower '
                    f'GraphRAGConfig.extraction_num_workers or BatchConfig.max_num_concurrent_batches '
                    f'so fewer batch jobs run at once, raise the quota, or raise '
                    f'BatchConfig.max_quota_wait_seconds - {e!s}'
                )
                logger.error(message)
                raise BatchJobError(message) from e
            delay = min(
                QUOTA_RETRY_INTERVAL_SECONDS
                + random.uniform(-QUOTA_RETRY_JITTER_SECONDS, QUOTA_RETRY_JITTER_SECONDS),
                remaining
            )
            logger.warning(
                f'Batch job quota for {model_id} is full, waiting {int(delay)} seconds for a job slot '
                f'to create {job_name} [time left: {int(remaining)} seconds of max_quota_wait_seconds: '
                f'{max_wait}, refusals: {refusals}] - {e!s}'
            )
            with _quota_wait_lock:
                _quota_wait_seconds += delay
            time.sleep(delay)
            continue

        if refusals:
            logger.info(
                f'Created batch job {job_name} after waiting {int(time.monotonic() - start)} '
                f'seconds for a job slot [refusals: {refusals}]'
            )
        return response

def create_and_run_batch_job(job_name_prefix:str,
                             bedrock_client: Any, 
                             timestamp:str, 
                             batch_suffix:str,
                             batch_config:BatchConfig,
                             input_key:str,
                             output_path:str,
                             model_id:str,
                             job_name:Optional[str]=None,
                             on_submitted:Optional[Callable[[str, str], None]]=None) -> Optional[str]:
    """
    Create and run a Bedrock batch inference job, returning its ARN.

    A caller that has to find this job again passes the name it wants, so the
    job says which run, partition and attempt it belongs to. Without one the
    name is the timestamped form, which is what a run that never restarts gets.

    on_submitted is called with the job's ARN and name once the job exists and
    before the wait begins, so a caller recording the job has the record down
    before the part of the work that can outlive the process.
    """
    try:
        job_name = job_name or batch_job_name(job_name_prefix, timestamp, suffix=batch_suffix)

        input_data_config = {
            's3InputDataConfig': {'s3Uri': f's3://{batch_config.bucket_name}/{input_key}'}
        }
        output_data_config = {
            's3OutputDataConfig': {'s3Uri': f's3://{batch_config.bucket_name}/{output_path}'}
        }

        if batch_config.s3_encryption_key_id:
            output_data_config['s3EncryptionKeyId'] = batch_config.s3_encryption_key_id

        start = time.time()

        job_args = {
            'roleArn': batch_config.role_arn,
            'modelId': model_id,
            'jobName': job_name,
            'inputDataConfig': input_data_config,
            'outputDataConfig': output_data_config,
        }
        if batch_config.subnet_ids and batch_config.security_group_ids:
            job_args['vpcConfig'] = {
                'subnetIds': batch_config.subnet_ids,
                'securityGroupIds': batch_config.security_group_ids
            }

        response = _create_job_when_quota_allows(bedrock_client, batch_config, job_args)

        job_arn = response.get('jobArn')

        input_file = input_key.split('/')[-1]

        logger.info(f'Created batch job [job_arn: {job_arn}, job_name: {job_name}, input_file: {input_file}]')

        if on_submitted is not None:
            on_submitted(job_arn, job_name)

        wait_for_job_completion(bedrock_client, job_arn, input_file)

        end = time.time()

        logger.debug(f'Batch job completed successfully [job_arn: {job_arn}, input_file: {input_file}] ({int(end - start)} seconds)')

        return job_arn

    except ClientError as e:
        logger.error(f'Error creating or running batch job: {str(e)}')
        raise BatchJobError(f'{e!s}') from e 

def wait_for_job_completion(bedrock_client: Any, job_arn: str, input_file:str) -> None:
    """Wait for a Bedrock batch job to complete."""
    status = 'Started'
    while status not in ['Completed', 'Failed', 'Stopped', 'PartiallyCompleted', 'Expired']:
        time.sleep(60)
        logger.debug(f'Waiting for batch job to complete... [job_arn: {job_arn}, input_file: {input_file}, status: {status}]')
        response = bedrock_client.get_model_invocation_job(jobIdentifier=job_arn)
        status = response['status']
    
    if status != 'Completed':
        logger.error(f'Batch job failed [job_arn: {job_arn}, input_file: {input_file}, status: {status}]')
        error = f'Batch job failed [job_arn: {job_arn}, input_file: {input_file}, status: {status}]'
        if response.get('message'):
            error += f" - {response['message']}"
        raise BatchJobError(error)
    
    

_MAX_PORTABLE_FILENAME_BYTES = 255
_WINDOWS_INVALID_FILENAME_CHARS = frozenset('<>:"|?*')
_WINDOWS_RESERVED_BASENAMES = frozenset(
    {'CON', 'PRN', 'AUX', 'NUL', 'CONIN$', 'CONOUT$'}
    | {f'COM{i}' for i in range(1, 10)}
    | {f'LPT{i}' for i in range(1, 10)}
    | {
        f'{prefix}{digit}'
        for prefix in ('COM', 'LPT')
        for digit in ('\u00b9', '\u00b2', '\u00b3')
    }
)


def _looks_like_windows_short_name(component: str) -> bool:
    """Return whether a component can address a generated DOS 8.3 alias."""
    stem, separator, extension = component.partition('.')
    prefix, tilde, suffix = stem.rpartition('~')
    return bool(
        tilde
        and prefix
        and suffix.isascii()
        and suffix.isdigit()
        and len(stem) <= 8
        and (not separator or ('.' not in extension and len(extension) <= 3))
    )


def _validated_s3_suffix_components(key: str, suffix: str) -> List[str]:
    """Split an S3 suffix whose components map one-to-one to native paths."""
    components = suffix.split('/')
    for component in components:
        if component in ('', '.', '..'):
            raise BatchJobError(
                f'Refusing to download S3 key {key!r}: invalid relative path '
                f'component {component!r}.'
            )
        try:
            component_size = len(component.encode('utf-8'))
        except UnicodeEncodeError:
            component_size = None
        if (
            '\x00' in component
            or component_size is None
            or component_size > _MAX_PORTABLE_FILENAME_BYTES
        ):
            raise BatchJobError(
                f'Refusing to download S3 key {key!r}: component {component!r} '
                'cannot be represented as a portable filename.'
            )
        if os.sep != '/' and (
            '\\' in component
            or bool(ntpath.splitdrive(component)[0])
            or _looks_like_windows_short_name(component)
            or any(
                char in _WINDOWS_INVALID_FILENAME_CHARS
                or unicodedata.category(char) == 'Cc'
                for char in component
            )
            or component.endswith(('.', ' '))
            or component.split('.', 1)[0].rstrip(' ').upper() in _WINDOWS_RESERVED_BASENAMES
        ):
            raise BatchJobError(
                f'Refusing to download S3 key {key!r}: component {component!r} '
                'cannot be represented injectively on Windows.'
            )
    return components


def _portable_destination_identity(components: List[str]) -> Tuple[str, ...]:
    """Return a conservative identity for paths on case-insensitive filesystems."""
    return tuple(
        unicodedata.normalize('NFC', component).casefold()
        for component in components
    )


@retry(stop=stop_after_attempt(3), wait=wait_exponential(multiplier=1, min=4, max=10))
def download_output_files(s3_client: Any, bucket_name:str, output_path:str, input_filename:str, local_directory:str) -> None:
    """Download output files from S3 by searching for a folder containing a file matching the input filename."""
    paginator = s3_client.get_paginator('list_objects_v2')
    pages = paginator.paginate(Bucket=bucket_name, Prefix=output_path)

    output_folder = None
    for page in pages:
        for obj in page.get('Contents', []):
            key = obj['Key']
            if posixpath.basename(key).startswith(input_filename):
                output_folder = posixpath.dirname(key)
                break
        if output_folder:
            break

    if not output_folder:
        raise BatchJobError(f"No folder containing a file matching '{input_filename}' was found in bucket {bucket_name}.")

    boundary_prefix = output_folder.rstrip('/') + '/'
    output_files = s3_client.list_objects_v2(
        Bucket=bucket_name,
        Prefix=boundary_prefix,
    )

    local_root = os.path.realpath(local_directory)
    destinations = {}
    downloads = []
    for obj in output_files.get('Contents', []):
        key = obj['Key']
        if key.endswith('/'):
            continue
        if not key.startswith(boundary_prefix):
            continue

        suffix = key[len(boundary_prefix):]
        components = _validated_s3_suffix_components(key, suffix)
        local_file_path = os.path.realpath(os.path.join(local_root, *components))
        try:
            common_root = os.path.commonpath((local_root, local_file_path))
        except ValueError:
            common_root = None
        if common_root is None or os.path.normcase(common_root) != os.path.normcase(local_root):
            raise BatchJobError(
                f'Refusing to download {key} to {local_file_path}, which is outside {local_root}.'
            )

        destination = _portable_destination_identity(components)
        for existing_destination, (existing_key, existing_path) in destinations.items():
            shared_length = min(len(destination), len(existing_destination))
            if destination[:shared_length] == existing_destination[:shared_length]:
                raise BatchJobError(
                    f'Refusing to download S3 keys {existing_key!r} and {key!r}: '
                    f'their local destinations {existing_path!r} and {local_file_path!r} '
                    'collide or have a file/directory conflict.'
                )
        destinations[destination] = (key, local_file_path)
        downloads.append((key, local_file_path))

    for key, local_file_path in downloads:
        os.makedirs(os.path.dirname(local_file_path), exist_ok=True)
        
        logger.debug(f'Started downloading {key} to {local_file_path}')
        s3_client.download_file(Bucket=bucket_name, Key=key, Filename=local_file_path)
        logger.debug(f'Finished downloading {key} to {local_file_path}')

def get_parse_output_text_fn(model_id:str):
    provider = _resolve_batch_model_provider(model_id)
    def parse_output(json_data):
        return _parse_output_text(json_data, provider.output_path, provider.output_mode)
    return parse_output

def process_batch_output_sync(local_output_directory:str, input_filename:str, llm:LLMCache, *,
                              retry_failed_record:Callable[[str], Any]):
    """
    Yield (record_id, output) for every record in a batch job's output.

    retry_failed_record(record_id) redoes a record the job failed. A retry
    that raises yields None.
    """
    success_count = 0
    failure_count = 0

    process_output_start = time.time()

    parse_output_text = get_parse_output_text_fn(llm.llm.model)

    logger.debug(f'[Batch outputs] Started processing all outputs for {input_filename}')

    error_records = []

    for filename in os.listdir(local_output_directory):
        if filename.startswith(input_filename):
            output_filepath = os.path.join(local_output_directory, filename)
            logger.debug(f'[Batch outputs] Started parsing output file {output_filepath}')
            with open(output_filepath, 'r', encoding='utf-8') as jsonl_file:
                for line in jsonl_file:
                    json_data = json.loads(line)
                    record_id = json_data.get('recordId')
                    error = json_data.get('error')
                    if not error:
                        model_output_text = parse_output_text(json_data)
                        success_count += 1
                        yield (record_id, model_output_text)
                    else:
                        error_records.append((record_id, error))

    if error_records:
        total_count = success_count + len(error_records)
        counts = f'succeeded: {success_count}, failed: {len(error_records)}, total: {total_count}'
        any_recoverable = any(
            isinstance(error, dict) and (error.get('retryable') is True or error.get('expired') is True)
            for (_, error) in error_records
        )
        if not success_count and not any_recoverable:
            first_error = error_records[0][1]
            first_error_message = (first_error.get('errorMessage') or first_error.get('errorCode') or first_error) if isinstance(first_error, dict) else first_error
            logger.error(f'[Batch outputs] Batch job failed every record [input_file: {input_filename}, {counts}]')
            raise BatchJobError(f'Batch job failed every record [input_file: {input_filename}, {counts}] - {first_error_message}')
        logger.warning(f'[Batch outputs] Batch job failed records, processing them individually [input_file: {input_filename}, {counts}]')

    for (record_id, error) in error_records:
        try:
            response = retry_failed_record(record_id)
        except Exception as e:
            logger.error(f'[Batch outputs] Error processing failed record {record_id}: {str(e)} [original_error: {str(error)}]')
            response = None
        if response is not None:
            success_count += 1
        else:
            failure_count += 1
        yield (record_id, response)

    process_output_end = time.time()
                        
    logger.debug(f'[Batch outputs] Finished parsing all outputs for {input_filename} [succeeded: {success_count}, failed: {failure_count}] ({int((process_output_end - process_output_start) * 1000)} millis)')
