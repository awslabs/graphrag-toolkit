# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

import dataclasses
import pickle

import pytest
from graphrag_toolkit.lexical_graph.indexing.extract.batch_config import BatchConfig


class TestBatchConfigInitialization:
    """Tests for BatchConfig initialization."""
    
    def test_initialization_with_required_fields(self):
        """Verify BatchConfig initializes with required fields only."""
        config = BatchConfig(
            role_arn="arn:aws:iam::123456789012:role/test-role",
            region="us-east-1",
            bucket_name="test-bucket"
        )
        
        assert config.role_arn == "arn:aws:iam::123456789012:role/test-role"
        assert config.region == "us-east-1"
        assert config.bucket_name == "test-bucket"
        assert config.key_prefix is None
        assert config.s3_encryption_key_id is None
        assert config.subnet_ids == []
        assert config.security_group_ids == []
        assert config.max_batch_size == 3000
        assert config.max_num_concurrent_batches == 3
        assert config.delete_on_success is True
    
    def test_initialization_with_all_fields(self):
        """Verify BatchConfig initializes with all fields."""
        config = BatchConfig(
            role_arn="arn:aws:iam::123456789012:role/test-role",
            region="us-west-2",
            bucket_name="my-bucket",
            key_prefix="data/batch/",
            s3_encryption_key_id="arn:aws:kms:us-west-2:123456789012:key/12345678",
            subnet_ids=["subnet-123", "subnet-456"],
            security_group_ids=["sg-123", "sg-456"],
            max_batch_size=10000,
            max_num_concurrent_batches=5,
            delete_on_success=False
        )
        
        assert config.role_arn == "arn:aws:iam::123456789012:role/test-role"
        assert config.region == "us-west-2"
        assert config.bucket_name == "my-bucket"
        assert config.key_prefix == "data/batch/"
        assert config.s3_encryption_key_id == "arn:aws:kms:us-west-2:123456789012:key/12345678"
        assert config.subnet_ids == ["subnet-123", "subnet-456"]
        assert config.security_group_ids == ["sg-123", "sg-456"]
        assert config.max_batch_size == 10000
        assert config.max_num_concurrent_batches == 5
        assert config.delete_on_success is False
    
    def test_initialization_with_custom_batch_settings(self):
        """Verify BatchConfig accepts custom batch size and concurrency settings."""
        config = BatchConfig(
            role_arn="arn:aws:iam::123456789012:role/test-role",
            region="eu-west-1",
            bucket_name="test-bucket",
            max_batch_size=50000,
            max_num_concurrent_batches=10
        )
        
        assert config.max_batch_size == 50000
        assert config.max_num_concurrent_batches == 10


class TestBatchConfigDefaults:
    """Tests for BatchConfig default values."""
    
    def test_default_max_batch_size(self):
        """The default max_batch_size must be 3000."""
        config = BatchConfig(
            role_arn="arn:aws:iam::123456789012:role/test-role",
            region="us-east-1",
            bucket_name="test-bucket"
        )
        
        assert config.max_batch_size == 3000
    
    def test_default_max_num_concurrent_batches(self):
        """Verify default max_num_concurrent_batches is 3."""
        config = BatchConfig(
            role_arn="arn:aws:iam::123456789012:role/test-role",
            region="us-east-1",
            bucket_name="test-bucket"
        )
        
        assert config.max_num_concurrent_batches == 3
    
    def test_default_delete_on_success(self):
        """Verify default delete_on_success is True."""
        config = BatchConfig(
            role_arn="arn:aws:iam::123456789012:role/test-role",
            region="us-east-1",
            bucket_name="test-bucket"
        )
        
        assert config.delete_on_success is True
    
    def test_default_optional_fields_are_none_or_empty(self):
        """Verify optional fields default to None or empty lists."""
        config = BatchConfig(
            role_arn="arn:aws:iam::123456789012:role/test-role",
            region="us-east-1",
            bucket_name="test-bucket"
        )
        
        assert config.key_prefix is None
        assert config.s3_encryption_key_id is None
        assert config.subnet_ids == []
        assert config.security_group_ids == []


class TestBatchConfigAutoTune:
    """Tests for the auto_tune flag and max_batch_size validation."""

    def test_default_auto_tune_is_false(self):
        """Verify auto_tune defaults to False so existing constructions are unaffected."""
        config = BatchConfig(
            role_arn="arn:aws:iam::123456789012:role/test-role",
            region="us-east-1",
            bucket_name="test-bucket"
        )

        assert config.auto_tune is False

    def test_auto_tune_can_be_enabled(self):
        """Verify auto_tune can be set to True."""
        config = BatchConfig(
            role_arn="arn:aws:iam::123456789012:role/test-role",
            region="us-east-1",
            bucket_name="test-bucket",
            auto_tune=True
        )

        assert config.auto_tune is True

    def test_construction_without_auto_tune_field_still_works(self):
        """Verify omitting auto_tune keeps prior behavior (backward compatibility)."""
        config = BatchConfig(
            role_arn="arn:aws:iam::123456789012:role/test-role",
            region="us-east-1",
            bucket_name="test-bucket",
            max_batch_size=10000,
            max_num_concurrent_batches=5,
            delete_on_success=False
        )

        assert config.auto_tune is False
        assert config.max_batch_size == 10000

    def test_max_batch_size_below_minimum_raises(self):
        """Verify max_batch_size below BEDROCK_MIN_BATCH_SIZE (100) raises ValueError."""
        with pytest.raises(ValueError):
            BatchConfig(
                role_arn="arn:aws:iam::123456789012:role/test-role",
                region="us-east-1",
                bucket_name="test-bucket",
                max_batch_size=99
            )

    def test_max_batch_size_above_maximum_raises(self):
        """Verify max_batch_size above BEDROCK_MAX_BATCH_SIZE (50000) raises ValueError."""
        with pytest.raises(ValueError):
            BatchConfig(
                role_arn="arn:aws:iam::123456789012:role/test-role",
                region="us-east-1",
                bucket_name="test-bucket",
                max_batch_size=50001
            )

    def test_max_batch_size_at_bounds_is_valid(self):
        """Verify max_batch_size exactly at the Bedrock bounds is accepted."""
        min_config = BatchConfig(
            role_arn="arn:aws:iam::123456789012:role/test-role",
            region="us-east-1",
            bucket_name="test-bucket",
            max_batch_size=100
        )
        max_config = BatchConfig(
            role_arn="arn:aws:iam::123456789012:role/test-role",
            region="us-east-1",
            bucket_name="test-bucket",
            max_batch_size=50000
        )

        assert min_config.max_batch_size == 100
        assert max_config.max_batch_size == 50000


class TestBatchConfigNetworkSettings:
    """Tests for BatchConfig network configuration."""
    
    def test_subnet_ids_single(self):
        """Verify subnet_ids accepts single subnet."""
        config = BatchConfig(
            role_arn="arn:aws:iam::123456789012:role/test-role",
            region="us-east-1",
            bucket_name="test-bucket",
            subnet_ids=["subnet-123"]
        )
        
        assert config.subnet_ids == ["subnet-123"]
    
    def test_subnet_ids_multiple(self):
        """Verify subnet_ids accepts multiple subnets."""
        config = BatchConfig(
            role_arn="arn:aws:iam::123456789012:role/test-role",
            region="us-east-1",
            bucket_name="test-bucket",
            subnet_ids=["subnet-123", "subnet-456", "subnet-789"]
        )
        
        assert len(config.subnet_ids) == 3
        assert "subnet-123" in config.subnet_ids
        assert "subnet-456" in config.subnet_ids
        assert "subnet-789" in config.subnet_ids
    
    def test_security_group_ids_single(self):
        """Verify security_group_ids accepts single security group."""
        config = BatchConfig(
            role_arn="arn:aws:iam::123456789012:role/test-role",
            region="us-east-1",
            bucket_name="test-bucket",
            security_group_ids=["sg-123"]
        )
        
        assert config.security_group_ids == ["sg-123"]
    
    def test_security_group_ids_multiple(self):
        """Verify security_group_ids accepts multiple security groups."""
        config = BatchConfig(
            role_arn="arn:aws:iam::123456789012:role/test-role",
            region="us-east-1",
            bucket_name="test-bucket",
            security_group_ids=["sg-123", "sg-456"]
        )
        
        assert len(config.security_group_ids) == 2
        assert "sg-123" in config.security_group_ids
        assert "sg-456" in config.security_group_ids


class TestBatchConfigS3Settings:
    """Tests for BatchConfig S3 configuration."""
    
    def test_s3_bucket_name(self):
        """Verify bucket_name is stored correctly."""
        config = BatchConfig(
            role_arn="arn:aws:iam::123456789012:role/test-role",
            region="us-east-1",
            bucket_name="my-special-bucket"
        )
        
        assert config.bucket_name == "my-special-bucket"
    
    def test_s3_key_prefix(self):
        """Verify key_prefix is stored correctly."""
        config = BatchConfig(
            role_arn="arn:aws:iam::123456789012:role/test-role",
            region="us-east-1",
            bucket_name="test-bucket",
            key_prefix="batch/processing/"
        )
        
        assert config.key_prefix == "batch/processing/"
    
    def test_s3_encryption_key_id(self):
        """Verify s3_encryption_key_id is stored correctly."""
        kms_key = "arn:aws:kms:us-east-1:123456789012:key/abcd1234"
        config = BatchConfig(
            role_arn="arn:aws:iam::123456789012:role/test-role",
            region="us-east-1",
            bucket_name="test-bucket",
            s3_encryption_key_id=kms_key
        )
        
        assert config.s3_encryption_key_id == kms_key


class TestBatchConfigQuotaWait:
    """Tests for max_quota_wait_seconds."""

    def test_default_max_quota_wait_seconds_is_an_hour(self):
        """Verify a create refused for the job quota is retried for up to 60 minutes by default."""
        config = BatchConfig(
            role_arn="arn:aws:iam::123456789012:role/test-role",
            region="us-east-1",
            bucket_name="test-bucket"
        )

        assert config.max_quota_wait_seconds == 3600

    def test_max_quota_wait_seconds_can_be_set(self):
        """Verify max_quota_wait_seconds accepts a custom value, including 0."""
        for seconds in (0, 3600):
            config = BatchConfig(
                role_arn="arn:aws:iam::123456789012:role/test-role",
                region="us-east-1",
                bucket_name="test-bucket",
                max_quota_wait_seconds=seconds
            )

            assert config.max_quota_wait_seconds == seconds

    def test_negative_max_quota_wait_seconds_raises(self):
        """Verify a negative max_quota_wait_seconds raises ValueError."""
        with pytest.raises(ValueError, match="max_quota_wait_seconds"):
            BatchConfig(
                role_arn="arn:aws:iam::123456789012:role/test-role",
                region="us-east-1",
                bucket_name="test-bucket",
                max_quota_wait_seconds=-1
            )

    def test_scheduling_is_left_unset_by_default(self):
        """Verify scheduling is None by default, so the pipeline can tell a default from a choice."""
        config = BatchConfig(role_arn="arn", region="us-east-1", bucket_name="test-bucket")

        assert config.scheduling is None

    def test_scheduling_accepts_waves(self):
        """Verify scheduling accepts 'waves'."""
        config = BatchConfig(role_arn="arn", region="us-east-1", bucket_name="test-bucket", scheduling="waves")

        assert config.scheduling == "waves"

    def test_scheduling_accepts_queue(self):
        """Verify scheduling accepts 'queue'."""
        config = BatchConfig(role_arn="arn", region="us-east-1", bucket_name="test-bucket", scheduling="queue")

        assert config.scheduling == "queue"

    def test_unknown_scheduling_raises(self):
        """Verify a scheduling that is neither 'waves' nor 'queue' raises ValueError."""
        with pytest.raises(ValueError, match="scheduling"):
            BatchConfig(role_arn="arn", region="us-east-1", bucket_name="test-bucket", scheduling="fifo")


class TestBatchConfigScheduling:
    """Tests for the scheduling setting."""

    @pytest.mark.parametrize("scheduling", ["Queue", "QUEUE", "Waves", " queue", "queue ", "", 1, ["queue"]])
    def test_scheduling_is_matched_exactly(self, scheduling):
        """Verify only the exact strings 'waves' and 'queue' are accepted."""
        with pytest.raises(ValueError, match="scheduling"):
            BatchConfig(role_arn="arn", region="us-east-1", bucket_name="test-bucket", scheduling=scheduling)

    def test_scheduling_survives_pickling_and_copying(self):
        """Verify a config sent to a worker process keeps its scheduling."""
        config = BatchConfig(role_arn="arn", region="us-east-1", bucket_name="test-bucket", scheduling="queue")

        assert pickle.loads(pickle.dumps(config)) == config
        assert pickle.loads(pickle.dumps(config)).scheduling == "queue"
        assert dataclasses.asdict(config)["scheduling"] == "queue"
        assert dataclasses.replace(config, max_batch_size=500).scheduling == "queue"
