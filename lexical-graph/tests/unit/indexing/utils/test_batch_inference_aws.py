# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Tests for AWS-dependent batch inference utilities.

Covers:
  - create_and_run_batch_job (success, with VPC config, ClientError)
  - create_and_run_batch_job waiting for a job slot when the batch job quota is full
  - wait_for_job_completion (Completed, Failed, Stopped, no message)
  - download_output_files (finds folder, no folder found)
"""

import os
import re
import uuid
import pytest
from unittest.mock import MagicMock, patch, call
from botocore.exceptions import ClientError

from graphrag_toolkit.lexical_graph import BatchJobError
from graphrag_toolkit.lexical_graph.indexing.extract.batch_config import BatchConfig


def _make_batch_config(**kwargs):
    defaults = dict(
        bucket_name="my-bucket",
        role_arn="arn:aws:iam::123456789012:role/MyRole",
        region="us-east-1",
        max_batch_size=1000,
        max_num_concurrent_batches=2,
        delete_on_success=False,
        subnet_ids=None,
        security_group_ids=None,
        s3_encryption_key_id=None,
        key_prefix=None,
    )
    defaults.update(kwargs)
    return BatchConfig(**defaults)


# ---------------------------------------------------------------------------
# create_and_run_batch_job
# ---------------------------------------------------------------------------

class TestCreateAndRunBatchJob:

    def _make_bedrock_client(self, job_arn="arn:aws:bedrock:us-east-1::job/abc"):
        client = MagicMock()
        client.create_model_invocation_job.return_value = {"jobArn": job_arn}
        return client

    def test_success_without_vpc(self):
        from graphrag_toolkit.lexical_graph.indexing.utils.batch_inference_utils import create_and_run_batch_job

        bedrock = self._make_bedrock_client()
        config = _make_batch_config()

        with patch(
            "graphrag_toolkit.lexical_graph.indexing.utils.batch_inference_utils.wait_for_job_completion"
        ) as mock_wait:
            create_and_run_batch_job(
                "extract-topics", bedrock, "20240101", "abc12",
                config, "inputs/file.jsonl", "outputs/", "anthropic.claude-v3"
            )
            mock_wait.assert_called_once()
            bedrock.create_model_invocation_job.assert_called_once()

    def test_success_with_vpc(self):
        from graphrag_toolkit.lexical_graph.indexing.utils.batch_inference_utils import create_and_run_batch_job

        bedrock = self._make_bedrock_client()
        config = _make_batch_config(
            subnet_ids=["subnet-abc"],
            security_group_ids=["sg-xyz"]
        )

        with patch(
            "graphrag_toolkit.lexical_graph.indexing.utils.batch_inference_utils.wait_for_job_completion"
        ):
            create_and_run_batch_job(
                "extract-topics", bedrock, "20240101", "abc12",
                config, "inputs/file.jsonl", "outputs/", "anthropic.claude-v3"
            )
            call_kwargs = bedrock.create_model_invocation_job.call_args[1]
            assert "vpcConfig" in call_kwargs

    @staticmethod
    def _submitted_names(prefix, calls, job_name=None):
        from graphrag_toolkit.lexical_graph.indexing.utils.batch_inference_utils import create_and_run_batch_job

        bedrock = MagicMock()
        bedrock.create_model_invocation_job.return_value = {"jobArn": "arn:aws:bedrock:us-east-1::job/abc"}
        names = []

        with patch(
            "graphrag_toolkit.lexical_graph.indexing.utils.batch_inference_utils.wait_for_job_completion"
        ):
            for i in range(calls):
                create_and_run_batch_job(
                    prefix, bedrock, "20261216-112100", f"{i % 3}-{uuid.uuid4().hex}",
                    _make_batch_config(), "inputs/file.jsonl", "outputs/", "anthropic.claude-v3",
                    job_name=job_name
                )
                names.append(bedrock.create_model_invocation_job.call_args[1]["jobName"])

        return names

    # The prefix is "extract-<description>s" for each description a batch extractor
    # uses, plus one long enough to need cutting.
    @pytest.mark.parametrize("prefix", ["extract-propositions", "extract-topics", "extract-" + "x" * 80])
    def test_a_job_name_given_no_name_fits_what_bedrock_accepts(self, prefix):
        from graphrag_toolkit.lexical_graph.indexing.extract.run_manifest import MAX_JOB_NAME

        names = self._submitted_names(prefix, 5)

        assert all(1 < len(name) <= MAX_JOB_NAME for name in names)
        # The pattern in Bedrock's CreateModelInvocationJob reference.
        assert all(re.fullmatch(r'[a-zA-Z0-9]{1,63}(-*[a-zA-Z0-9+\-.]){0,63}', name) for name in names)
        assert all(name.startswith(prefix[:20]) for name in names)

    def test_job_names_are_not_repeated_over_a_thousand_calls(self):
        names = self._submitted_names("extract-propositions", 1000)

        assert len(set(names)) == 1000

    @pytest.mark.parametrize("prefix", ["extract-propositions", "extract-topics"])
    def test_a_name_made_from_a_run_id_is_sent_as_it_is_and_fits(self, prefix):
        from graphrag_toolkit.lexical_graph.indexing.extract.run_manifest import MAX_JOB_NAME, batch_job_name

        given = batch_job_name(prefix, "a-long-run-id-of-some-length", "p" * 16, 12, suffix=f"0-{uuid.uuid4().hex}")

        assert self._submitted_names(prefix, 1, job_name=given) == [given]
        assert len(given) <= MAX_JOB_NAME

    def test_client_error_raises_batch_job_error(self):
        from graphrag_toolkit.lexical_graph.indexing.utils.batch_inference_utils import create_and_run_batch_job

        bedrock = MagicMock()
        bedrock.create_model_invocation_job.side_effect = ClientError(
            {"Error": {"Code": "ValidationException", "Message": "bad input"}},
            "CreateModelInvocationJob"
        )
        config = _make_batch_config()

        with pytest.raises(BatchJobError):
            create_and_run_batch_job(
                "extract-topics", bedrock, "20240101", "abc12",
                config, "inputs/file.jsonl", "outputs/", "anthropic.claude-v3"
            )


# ---------------------------------------------------------------------------
# create_and_run_batch_job: waiting for a job slot
# ---------------------------------------------------------------------------

QUOTA_MESSAGE = "The number of requests exceeds the service quota. Resubmit your request later."


def _quota_exceeded():
    return ClientError(
        {"Error": {"Code": "ServiceQuotaExceededException", "Message": QUOTA_MESSAGE}},
        "CreateModelInvocationJob"
    )


class _Clock:
    """
    Stands in for the time and random modules in batch_inference_utils, so a
    wait takes no time and its jitter is whatever the test sets.
    """

    def __init__(self):
        self.now = 0.0
        self.sleeps = []

    def time(self):
        return self.now

    def monotonic(self):
        return self.now

    def sleep(self, seconds):
        self.sleeps.append(seconds)
        self.now += seconds

    jitter = 0.0

    def uniform(self, low, high):
        assert low <= self.jitter <= high
        return self.jitter


@pytest.fixture
def clock(monkeypatch):
    from graphrag_toolkit.lexical_graph.indexing.utils import batch_inference_utils

    clock = _Clock()
    monkeypatch.setattr(batch_inference_utils, "time", clock)
    monkeypatch.setattr(batch_inference_utils, "random", clock)
    monkeypatch.setattr(batch_inference_utils, "wait_for_job_completion", MagicMock())
    return clock


def _run(bedrock, config, on_submitted=None):
    from graphrag_toolkit.lexical_graph.indexing.utils.batch_inference_utils import create_and_run_batch_job

    return create_and_run_batch_job(
        "extract-topics", bedrock, "20240101", "abc12",
        config, "inputs/file.jsonl", "outputs/", "anthropic.claude-v3",
        on_submitted=on_submitted,
    )


class TestWaitingForABatchJobSlot:

    JOB_ARN = "arn:aws:bedrock:us-east-1:123456789012:model-invocation-job/abc"

    def test_a_create_refused_for_quota_is_tried_again_once_a_minute_until_a_slot_frees(self, clock):
        bedrock = MagicMock()
        bedrock.create_model_invocation_job.side_effect = [
            _quota_exceeded(), _quota_exceeded(), {"jobArn": self.JOB_ARN}
        ]
        on_submitted = MagicMock()

        job_arn = _run(bedrock, _make_batch_config(), on_submitted)

        assert job_arn == self.JOB_ARN
        assert bedrock.create_model_invocation_job.call_count == 3
        assert clock.sleeps == [60, 60]
        on_submitted.assert_called_once_with(self.JOB_ARN, "extract-topics-20240101-abc12")

    def test_the_time_spent_waiting_is_reported_once(self, clock):
        from graphrag_toolkit.lexical_graph.indexing.utils.batch_inference_utils import take_quota_wait_seconds

        take_quota_wait_seconds()
        bedrock = MagicMock()
        bedrock.create_model_invocation_job.side_effect = [
            _quota_exceeded(), _quota_exceeded(), {"jobArn": self.JOB_ARN}
        ]
        clock.jitter = 5

        _run(bedrock, _make_batch_config())

        assert take_quota_wait_seconds() == 130
        assert take_quota_wait_seconds() == 0

    def test_every_try_sends_the_same_job(self, clock):
        bedrock = MagicMock()
        bedrock.create_model_invocation_job.side_effect = [
            _quota_exceeded(), {"jobArn": self.JOB_ARN}
        ]
        config = _make_batch_config(subnet_ids=["subnet-abc"], security_group_ids=["sg-xyz"])

        _run(bedrock, config)

        first, second = bedrock.create_model_invocation_job.call_args_list
        assert first == second
        assert first.kwargs["jobName"] == "extract-topics-20240101-abc12"
        assert first.kwargs["vpcConfig"] == {"subnetIds": ["subnet-abc"], "securityGroupIds": ["sg-xyz"]}

    def test_the_wait_ends_once_max_quota_wait_seconds_pass(self, clock):
        from graphrag_toolkit.lexical_graph.indexing.utils import batch_inference_utils

        bedrock = MagicMock()
        bedrock.create_model_invocation_job.side_effect = _quota_exceeded()
        on_submitted = MagicMock()

        with pytest.raises(BatchJobError) as raised:
            _run(bedrock, _make_batch_config(max_quota_wait_seconds=150), on_submitted)

        # Tried at 0, 60, 120 and, last, at the 150-second limit.
        assert bedrock.create_model_invocation_job.call_count == 4
        assert clock.sleeps == [60, 60, 30]
        assert isinstance(raised.value.__cause__, ClientError)
        on_submitted.assert_not_called()
        batch_inference_utils.wait_for_job_completion.assert_not_called()

    def test_the_error_names_the_quota_the_model_and_the_job(self, clock):
        bedrock = MagicMock()
        bedrock.create_model_invocation_job.side_effect = _quota_exceeded()

        with pytest.raises(BatchJobError) as raised:
            _run(bedrock, _make_batch_config(max_quota_wait_seconds=90))

        message = str(raised.value)
        assert "Sum of in-progress and submitted batch inference jobs" in message
        assert "anthropic.claude-v3" in message
        assert "extract-topics-20240101-abc12" in message
        assert "no job slot freed up in 90 seconds" in message
        assert "max_quota_wait_seconds: 90" in message
        assert "Lower GraphRAGConfig.extraction_num_workers or BatchConfig.max_num_concurrent_batches" in message
        assert QUOTA_MESSAGE in message

    def test_a_wait_of_zero_fails_on_the_first_refusal(self, clock):
        bedrock = MagicMock()
        bedrock.create_model_invocation_job.side_effect = _quota_exceeded()

        with pytest.raises(BatchJobError, match="Sum of in-progress and submitted batch inference jobs"):
            _run(bedrock, _make_batch_config(max_quota_wait_seconds=0))

        assert bedrock.create_model_invocation_job.call_count == 1
        assert clock.sleeps == []

    @pytest.mark.parametrize("code", ["ValidationException", "AccessDeniedException", "ThrottlingException"])
    def test_other_errors_are_not_waited_out(self, clock, code):
        bedrock = MagicMock()
        bedrock.create_model_invocation_job.side_effect = ClientError(
            {"Error": {"Code": code, "Message": "no"}}, "CreateModelInvocationJob"
        )

        with pytest.raises(BatchJobError, match=code):
            _run(bedrock, _make_batch_config())

        assert bedrock.create_model_invocation_job.call_count == 1
        assert clock.sleeps == []

    def test_each_wait_is_logged_with_the_job_name_and_the_time_left(self, clock, caplog):
        bedrock = MagicMock()
        bedrock.create_model_invocation_job.side_effect = [
            _quota_exceeded(), _quota_exceeded(), _quota_exceeded(), {"jobArn": self.JOB_ARN}
        ]

        with caplog.at_level("INFO", logger="graphrag_toolkit.lexical_graph.indexing.utils.batch_inference_utils"):
            _run(bedrock, _make_batch_config(max_quota_wait_seconds=600))

        waits = [r.getMessage() for r in caplog.records if r.levelname == "WARNING"]
        assert len(waits) == 3
        for wait, time_left in zip(waits, (600, 540, 480)):
            assert "extract-topics-20240101-abc12" in wait
            assert "waiting 60 seconds for a job slot" in wait
            assert f"time left: {time_left} seconds of max_quota_wait_seconds: 600" in wait
        assert any(
            r.levelname == "INFO" and "after waiting 180 seconds for a job slot" in r.getMessage()
            for r in caplog.records
        )

    @pytest.mark.parametrize("jitter", [-10.0, 10.0])
    def test_each_wait_is_jittered_by_up_to_ten_seconds_either_way(self, clock, jitter):
        clock.jitter = jitter
        bedrock = MagicMock()
        bedrock.create_model_invocation_job.side_effect = [
            _quota_exceeded(), _quota_exceeded(), {"jobArn": self.JOB_ARN}
        ]

        _run(bedrock, _make_batch_config())

        assert clock.sleeps == [60 + jitter, 60 + jitter]

    def test_jittered_waits_spread_between_fifty_and_seventy_seconds(self, monkeypatch):
        # The real random module, so workers refused together do not wait alike.
        from graphrag_toolkit.lexical_graph.indexing.utils import batch_inference_utils

        sleeps = []
        monkeypatch.setattr(batch_inference_utils.time, "sleep", sleeps.append)
        monkeypatch.setattr(batch_inference_utils, "wait_for_job_completion", MagicMock())
        bedrock = MagicMock()
        bedrock.create_model_invocation_job.side_effect = [_quota_exceeded()] * 20 + [{"jobArn": self.JOB_ARN}]

        _run(bedrock, _make_batch_config())

        assert len(sleeps) == 20
        assert all(50 <= s <= 70 for s in sleeps)
        assert len(set(sleeps)) > 1

    def test_botocore_passes_the_quota_error_through_to_the_wait(self, clock):
        # A real Bedrock client, built as GraphRAGConfig builds it, answered
        # from a before-send handler. Each refusal reaches the wait as one
        # call: botocore's standard retry mode does not retry this error.
        import json
        import boto3
        from botocore.awsrequest import AWSResponse
        from graphrag_toolkit.lexical_graph.config import ResilientClient

        config = MagicMock()
        config.session = boto3.Session(
            aws_access_key_id="test", aws_secret_access_key="test", region_name="us-east-1"
        )
        bedrock = ResilientClient(config, "bedrock")
        calls = []

        class Body:
            def __init__(self, payload):
                self.payload = json.dumps(payload).encode()

            def stream(self, **kwargs):
                yield self.payload

        def respond(request, **kwargs):
            calls.append(request)
            if len(calls) <= 2:
                return AWSResponse(
                    request.url, 400,
                    {"x-amzn-errortype": "ServiceQuotaExceededException", "content-type": "application/json"},
                    Body({"message": QUOTA_MESSAGE}),
                )
            return AWSResponse(
                request.url, 200, {"content-type": "application/json"},
                Body({"jobArn": self.JOB_ARN}),
            )

        bedrock._client.meta.events.register("before-send.bedrock.CreateModelInvocationJob", respond)

        with patch("time.sleep"):
            job_arn = _run(bedrock, _make_batch_config())

        assert job_arn == self.JOB_ARN
        assert len(calls) == 3
        assert clock.sleeps == [60, 60]


# ---------------------------------------------------------------------------
# wait_for_job_completion
# ---------------------------------------------------------------------------

class TestWaitForJobCompletion:

    def test_completes_successfully(self):
        from graphrag_toolkit.lexical_graph.indexing.utils.batch_inference_utils import wait_for_job_completion

        bedrock = MagicMock()
        bedrock.get_model_invocation_job.return_value = {"status": "Completed"}

        with patch("graphrag_toolkit.lexical_graph.indexing.utils.batch_inference_utils.time.sleep"):
            wait_for_job_completion(bedrock, "arn:job/abc", "file.jsonl")

        bedrock.get_model_invocation_job.assert_called_once_with(jobIdentifier="arn:job/abc")

    def test_failed_status_raises_batch_job_error(self):
        from graphrag_toolkit.lexical_graph.indexing.utils.batch_inference_utils import wait_for_job_completion

        bedrock = MagicMock()
        bedrock.get_model_invocation_job.return_value = {
            "status": "Failed",
            "message": "Something went wrong"
        }

        with patch("graphrag_toolkit.lexical_graph.indexing.utils.batch_inference_utils.time.sleep"):
            with pytest.raises(BatchJobError, match="Batch job failed"):
                wait_for_job_completion(bedrock, "arn:job/abc", "file.jsonl")

    def test_stopped_status_raises_batch_job_error(self):
        from graphrag_toolkit.lexical_graph.indexing.utils.batch_inference_utils import wait_for_job_completion

        bedrock = MagicMock()
        bedrock.get_model_invocation_job.return_value = {
            "status": "Stopped",
            "message": "Stopped by user"
        }

        with patch("graphrag_toolkit.lexical_graph.indexing.utils.batch_inference_utils.time.sleep"):
            with pytest.raises(BatchJobError):
                wait_for_job_completion(bedrock, "arn:job/abc", "file.jsonl")

    @pytest.mark.parametrize("status", ["PartiallyCompleted", "Expired", "Failed", "Stopped"])
    def test_a_response_with_no_message_still_raises_batch_job_error(self, status):
        from graphrag_toolkit.lexical_graph.indexing.utils.batch_inference_utils import wait_for_job_completion

        bedrock = MagicMock()
        bedrock.get_model_invocation_job.return_value = {"status": status}

        with patch("graphrag_toolkit.lexical_graph.indexing.utils.batch_inference_utils.time.sleep"):
            with pytest.raises(BatchJobError, match=f"status: {status}]$"):
                wait_for_job_completion(bedrock, "arn:job/abc", "file.jsonl")

    def test_the_message_is_kept_when_bedrock_sends_one(self):
        from graphrag_toolkit.lexical_graph.indexing.utils.batch_inference_utils import wait_for_job_completion

        bedrock = MagicMock()
        bedrock.get_model_invocation_job.return_value = {
            "status": "Failed",
            "message": "Something went wrong"
        }

        with patch("graphrag_toolkit.lexical_graph.indexing.utils.batch_inference_utils.time.sleep"):
            with pytest.raises(BatchJobError, match="status: Failed] - Something went wrong$"):
                wait_for_job_completion(bedrock, "arn:job/abc", "file.jsonl")

    def test_polls_until_terminal_status(self):
        from graphrag_toolkit.lexical_graph.indexing.utils.batch_inference_utils import wait_for_job_completion

        bedrock = MagicMock()
        bedrock.get_model_invocation_job.side_effect = [
            {"status": "InProgress"},
            {"status": "InProgress"},
            {"status": "Completed"},
        ]

        with patch("graphrag_toolkit.lexical_graph.indexing.utils.batch_inference_utils.time.sleep"):
            wait_for_job_completion(bedrock, "arn:job/abc", "file.jsonl")

        assert bedrock.get_model_invocation_job.call_count == 3


# ---------------------------------------------------------------------------
# download_output_files
# ---------------------------------------------------------------------------

class TestDownloadOutputFiles:

    def test_finds_folder_and_downloads(self, tmp_path):
        from graphrag_toolkit.lexical_graph.indexing.utils.batch_inference_utils import download_output_files

        s3 = MagicMock()
        paginator = MagicMock()
        s3.get_paginator.return_value = paginator

        # Simulate paginator returning one page with one object whose key starts with input_filename
        paginator.paginate.return_value = [
            {"Contents": [{"Key": "outputs/folder/my-input.jsonl.out"}]}
        ]

        s3.list_objects_v2.return_value = {
            "Contents": [{"Key": "outputs/folder/my-input.jsonl.out"}]
        }

        download_output_files(s3, "my-bucket", "outputs/", "my-input.jsonl", str(tmp_path))

        s3.download_file.assert_called_once()

    def test_no_folder_found_raises_batch_job_error(self):
        from graphrag_toolkit.lexical_graph.indexing.utils.batch_inference_utils import download_output_files
        from tenacity import RetryError

        s3 = MagicMock()
        paginator = MagicMock()
        s3.get_paginator.return_value = paginator
        paginator.paginate.return_value = [{"Contents": [{"Key": "outputs/other-file.txt"}]}]

        with patch("graphrag_toolkit.lexical_graph.indexing.utils.batch_inference_utils.time.sleep"):
            with pytest.raises((BatchJobError, RetryError)):
                download_output_files(s3, "my-bucket", "outputs/", "my-input.jsonl", "/tmp/out")
