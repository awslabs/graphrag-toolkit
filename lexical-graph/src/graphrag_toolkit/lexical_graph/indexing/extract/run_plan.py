# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

import json
import logging
import posixpath

from collections import Counter
from dataclasses import MISSING, dataclass, field, asdict, fields
from typing import TYPE_CHECKING, Any, Dict, List, Optional

from botocore.exceptions import ClientError

from graphrag_toolkit.lexical_graph.config import GraphRAGConfig
from graphrag_toolkit.lexical_graph.indexing.extract.run_store import RunArtifactStore, RunRecordError

if TYPE_CHECKING:
    from graphrag_toolkit.lexical_graph.indexing.load.s3_based_docs import S3BasedDocs

logger = logging.getLogger(__name__)

PLAN_NAME = 'plan.json'

# The settings a restart must find unchanged. A run that changed one of these
# would submit different jobs from the run it is continuing, and pay for work
# already done.
#
# The worker count is not among them. Extraction clamps it to the host's core
# count, so a restart on a smaller machine offers a smaller number through no
# choice of the operator's. The recorded count is adopted instead, which is
# what pinning it was for. The batch job size is adopted the same way, so a
# restart after the default changed cuts the jobs the first run cut.
#
# The scheduling mode is: waves and queues cut their jobs differently, so a
# restart under the other would submit jobs the first run never recorded.
SPLIT_DECIDING = ('batch_size', 'scheduling')

# What a plan that does not record a setting stands for. A plan written before
# queue scheduling existed ran in waves.
RECORDED_AS_WHEN_ABSENT = {'scheduling': 'waves'}

# Codes S3 and S3-compatible endpoints use when a conditional write loses.
ALREADY_WRITTEN_CODES = ('PreconditionFailed', 'ConditionalRequestConflict', '412')


class RunPlanMismatch(Exception):
    """A restart whose configuration differs from the plan it is continuing."""


@dataclass
class RunPlan:
    """
    What a run fixed before it submitted any work: the document order, the
    settings that divide them, and the configuration it ran under.

    max_batch_size is the batch job size every batch extractor shared. It is
    None when the run had no batch extractor, when its extractors differed, or
    when the plan was written before job sizes were recorded.

    scheduling is 'waves' or 'queue'. It is None in a plan written before it
    was recorded, which ran in waves.
    """

    run_id:str
    document_ids:List[str]
    num_workers:int
    batch_size:int
    config:Dict[str, Any] = field(default_factory=dict)
    max_batch_size:Optional[int] = None
    scheduling:Optional[str] = None

    def to_json(self) -> str:
        return json.dumps(asdict(self), indent=4)

    @classmethod
    def from_json(cls, body:str) -> 'RunPlan':
        """
        A plan read back from storage.

        Fields this version does not know are dropped, so a plan written by a
        later build still restarts rather than failing on every attempt. A plan
        that lost a field it cannot do without says which, rather than failing
        as a missing argument.
        """
        recorded = json.loads(body)
        known = {f.name for f in fields(cls)}

        unknown = sorted(set(recorded) - known)
        if unknown:
            logger.warning(f'Ignoring run plan fields this version does not know {unknown}')

        required = [f.name for f in fields(cls) if f.default is MISSING and f.default_factory is MISSING]
        missing = [name for name in required if name not in recorded]
        if missing:
            raise RunRecordError(f'A run plan is missing {missing}')

        return cls(**{name: value for name, value in recorded.items() if name in known})


class RunPlanStore(RunArtifactStore):
    """
    Where a run's plan is kept, beside the collection it divides.

    A plan is written once and read on every restart of the same run id.
    """

    def key(self, run_id:str) -> str:
        return posixpath.join(self.run_path(run_id), PLAN_NAME)

    def manifest_store(self, run_id:str):
        """
        Where this run records what it did with each partition. The manifests
        sit beside the plan, under the same run, so one set of coordinates
        answers for both.
        """
        from graphrag_toolkit.lexical_graph.indexing.extract.run_manifest import RunManifestStore

        return RunManifestStore(
            bucket_name=self.bucket_name,
            key_prefix=self.key_prefix,
            collection_id=self.collection_id,
            run_id=run_id,
            s3_encryption_key_id=self.s3_encryption_key_id,
        )

    def staging_handler(self, run_id:str, **handler_kwargs) -> 'S3BasedDocs':
        """
        Where this run stages its documents, skipping whatever an earlier
        attempt of the same run already stored whole.

        The store names the collection, so the handler and the records cannot
        disagree about which one they mean, and the operator has one call
        rather than four ordered ones. The skip is the collection's, not the
        run's: a source an earlier run of any id stored whole is left where it
        is, and so is a source put there with a marker by anything else that
        can write to the collection. A run pointed at an empty collection skips
        nothing, so this is how a first run builds its handler too.

        The pipeline cannot do this itself: it holds the records, and the
        handler is composed separately downstream of it.
        """
        from graphrag_toolkit.lexical_graph.indexing.extract.resume import plan_resume
        from graphrag_toolkit.lexical_graph.indexing.load.s3_based_docs import S3BasedDocs

        region = handler_kwargs.pop('region', None) or GraphRAGConfig.aws_region
        for_jsonl = handler_kwargs.get('for_jsonl', False)

        report = plan_resume(
            self.manifest_store(run_id), GraphRAGConfig.s3,
            for_jsonl=for_jsonl, num_threads=handler_kwargs.get('num_threads'),
        )

        return S3BasedDocs(
            region=region,
            bucket_name=self.bucket_name,
            key_prefix=self.key_prefix,
            collection_id=self.collection_id,
            s3_encryption_key_id=self.s3_encryption_key_id,
            skip_source_ids=report.staged_source_ids,
            **handler_kwargs,
        )

    def read(self, run_id:str, s3_client) -> Optional[RunPlan]:
        """The plan this run started with, or None if it has not started."""
        body = self._read_json(self.key(run_id), s3_client)

        return RunPlan.from_json(body) if body is not None else None

    def write(self, plan:RunPlan, s3_client):
        """Store a plan, failing if this run already has one."""
        key = self.key(plan.run_id)
        logger.debug(f'Writing run plan to S3 [bucket: {self.bucket_name}, key: {key}]')
        self._put(key, plan.to_json(), 'application/json', s3_client, only_if_absent=True)

    def resolve(self, plan:RunPlan, s3_client=None) -> RunPlan:
        """
        The plan this run obeys: the recorded one if the run has started, the
        one offered if it has not. A recorded plan is never overwritten.

        Raises RunPlanMismatch when a setting that decides the division differs.
        """
        s3_client = s3_client if s3_client is not None else GraphRAGConfig.s3

        recorded = self.read(plan.run_id, s3_client)

        if recorded is None:
            try:
                self.write(plan, s3_client)
                return plan
            except ClientError as e:
                if e.response.get('Error', {}).get('Code') not in ALREADY_WRITTEN_CODES:
                    raise
                # Another run of this id wrote first. Its plan is the one to obey.
                logger.debug(f'A concurrent run wrote this plan first [run_id: {plan.run_id}]')
                recorded = self.read(plan.run_id, s3_client)

        _check_against(recorded, plan)

        return recorded


def _deciding(plan:RunPlan, setting:str):
    """The value of a setting that decides the division, as the plan stands for it."""
    value = getattr(plan, setting)
    return RECORDED_AS_WHEN_ABSENT.get(setting) if value is None else value


def _check_against(recorded:RunPlan, current:RunPlan):
    """Whether a restart may continue the run it found, and why not if it may not."""
    for setting in SPLIT_DECIDING:
        was = _deciding(recorded, setting)
        now = _deciding(current, setting)
        if was != now:
            raise RunPlanMismatch(
                f'{setting} differs from the plan this run started with '
                f'[recorded: {was!r}, now: {now!r}]. '
                f'A changed {setting} is a new run, not a restart of this one.'
            )

    # Counted rather than compared as sets: two documents with the same content
    # share an id, and losing one of them changes the division.
    recorded_ids = Counter(recorded.document_ids)
    current_ids = Counter(current.document_ids)

    gone = sorted((recorded_ids - current_ids).elements())
    added = sorted((current_ids - recorded_ids).elements())

    if gone or added:
        raise RunPlanMismatch(
            f'the collection differs from the plan this run started with '
            f'[no longer present: {gone}, not in the plan: {added}]. '
            f'A changed collection is a new run, not a restart of this one.'
        )

    # Everything else is recorded for diagnosis rather than enforced. A changed
    # model or region does not move a document into a different job.
    unset = object()
    for name in sorted(set(recorded.config) | set(current.config)):
        was = recorded.config.get(name, unset)
        now = current.config.get(name, unset)
        if was != now:
            logger.warning(
                f'Continuing a run under a changed setting that does not decide how the '
                f'collection divides [{name}: recorded '
                f'{"unset" if was is unset else was}, now {"unset" if now is unset else now}]'
            )
