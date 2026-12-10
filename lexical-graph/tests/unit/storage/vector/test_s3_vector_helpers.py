# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Tests for the pure helpers in storage/vector/s3_vector_indexes."""

import json
from unittest.mock import MagicMock, patch, PropertyMock

import pytest
from botocore.exceptions import ClientError
from llama_index.core.schema import QueryBundle, TextNode
from llama_index.core.vector_stores.types import (
    FilterCondition,
    FilterOperator,
    MetadataFilter,
    MetadataFilters,
)

from graphrag_toolkit.lexical_graph.errors import ConfigurationError
from graphrag_toolkit.lexical_graph.metadata import FilterConfig
from graphrag_toolkit.lexical_graph.tenant_id import TenantId
import graphrag_toolkit.lexical_graph.storage.vector.s3_vector_indexes as svi
from graphrag_toolkit.lexical_graph.storage.vector.s3_vector_indexes import (
    _node_to_s3_vector,
    check_vector_bucket,
    filter_config_to_s3_filters,
    formatter_for_type,
    node_to_s3_vector,
    parse_metadata_filters_recursive,
    search_vectors,
    s3_vector_to_dict,
    to_s3_operator,
    validate_metadata_limits,
)


def _eq(key, value):
    return MetadataFilter(key=key, value=value, operator=FilterOperator.EQ)


class TestToS3Operator:
    @pytest.mark.parametrize('op,expected', [
        (FilterOperator.EQ, '$eq'),
        (FilterOperator.GT, '$gt'),
        (FilterOperator.LT, '$lt'),
        (FilterOperator.NE, '$ne'),
        (FilterOperator.GTE, '$gte'),
        (FilterOperator.LTE, '$lte'),
        (FilterOperator.IS_EMPTY, '$exists'),
    ])
    def test_known_operators(self, op, expected):
        operator, _ = to_s3_operator(op)
        assert operator == expected

    def test_unsupported_operator_raises(self):
        with pytest.raises(ValueError, match='Unsupported filter operator'):
            to_s3_operator(FilterOperator.TEXT_MATCH)


class TestFormatterForType:
    def test_text_returns_the_bare_string(self):
        # No quoting: the value goes into a dict for boto3, not into JSON text.
        assert formatter_for_type('text')('hello') == 'hello'

    def test_numeric_returns_a_number(self):
        # The filter dict must carry real numbers, which json.loads used to supply.
        assert formatter_for_type('int')('5') == 5
        assert formatter_for_type('float')('2.5') == 2.5
        assert isinstance(formatter_for_type('int')('5'), int)
        assert isinstance(formatter_for_type('float')('2.5'), float)

    def test_timestamp_returns_an_unquoted_iso_string(self):
        assert formatter_for_type('timestamp')('2024-01-15T10:30:00') == '2024-01-15T10:30:00'

    def test_unsupported_type_raises(self):
        with pytest.raises(ValueError, match='Unsupported type name'):
            formatter_for_type('boolean')


class TestParseMetadataFiltersRecursive:
    def test_eq_filter_produces_eq_clause(self):
        result = parse_metadata_filters_recursive(MetadataFilters(
            filters=[_eq('category', 'tech')], condition=FilterCondition.AND,
        ))
        assert result == {'$and': [{'source.metadata.category': {'$eq': 'tech'}}]}

    def test_and_condition(self):
        result = parse_metadata_filters_recursive(MetadataFilters(
            filters=[_eq('a', 'x'), _eq('b', 'y')], condition=FilterCondition.AND,
        ))
        assert '$and' in result

    def test_or_condition(self):
        result = parse_metadata_filters_recursive(MetadataFilters(
            filters=[_eq('a', 'x'), _eq('b', 'y')], condition=FilterCondition.OR,
        ))
        assert '$or' in result

    @pytest.mark.parametrize('condition', [FilterCondition.AND, FilterCondition.OR])
    def test_empty_filter_group_returns_empty_filter(self, condition):
        filters = MetadataFilters(filters=[], condition=condition)

        assert parse_metadata_filters_recursive(filters) == {}

    @pytest.mark.parametrize('condition', [FilterCondition.AND, FilterCondition.OR])
    def test_nested_empty_filter_group_returns_empty_filter(self, condition):
        filters = MetadataFilters(
            filters=[MetadataFilters(filters=[], condition=FilterCondition.AND)],
            condition=condition,
        )

        assert parse_metadata_filters_recursive(filters) == {}

    @pytest.mark.parametrize('condition', [FilterCondition.AND, FilterCondition.OR])
    def test_nested_empty_filter_group_is_ignored_next_to_valid_filter(self, condition):
        valid_filter = _eq('category', 'tech')
        filters = MetadataFilters(
            filters=[
                MetadataFilters(filters=[], condition=FilterCondition.AND),
                valid_filter,
            ],
            condition=condition,
        )
        expected = MetadataFilters(filters=[valid_filter], condition=condition)

        assert (
            parse_metadata_filters_recursive(filters)
            == parse_metadata_filters_recursive(expected)
        )

    def test_empty_not_filter_group_remains_unsupported(self):
        filters = MetadataFilters(filters=[], condition=FilterCondition.NOT)

        with pytest.raises(ValueError, match='Unsupported filters condition'):
            parse_metadata_filters_recursive(filters)

    def test_not_condition_with_bare_filter_raises(self):
        filters = MetadataFilters(filters=[_eq('a', 'x')], condition=FilterCondition.NOT)
        with pytest.raises(ValueError, match='Expected MetadataFilters'):
            parse_metadata_filters_recursive(filters)

    def test_unsupported_condition_raises(self):
        filters = MetadataFilters(filters=[_eq('a', 'x')], condition=FilterCondition.NOT)
        # NOT is not supported in S3-style filters, even with nested MetadataFilters.
        inner = MetadataFilters(filters=[_eq('a', 'x')], condition=FilterCondition.AND)
        outer = MetadataFilters(filters=[inner], condition=FilterCondition.NOT)
        with pytest.raises(ValueError, match='Unsupported filters condition'):
            parse_metadata_filters_recursive(outer)


class TestFilterConfigToS3Filters:
    def test_none_returns_none(self):
        assert filter_config_to_s3_filters(None) is None

    def test_no_source_filters_returns_none(self):
        assert filter_config_to_s3_filters(FilterConfig()) is None

    def test_passes_through_to_recursive(self):
        config = FilterConfig(source_filters=MetadataFilters(
            filters=[_eq('a', 'x')], condition=FilterCondition.AND,
        ))
        result = filter_config_to_s3_filters(config)
        assert '$and' in result

    def test_empty_source_filter_group_returns_empty_filter(self):
        config = FilterConfig(source_filters=MetadataFilters(
            filters=[], condition=FilterCondition.AND,
        ))

        assert filter_config_to_s3_filters(config) is None

    def test_a_filter_that_matches_nothing_is_refused(self):
        config = FilterConfig(source_filters=MetadataFilters(
            filters=[], condition=FilterCondition.OR,
        ))

        with pytest.raises(ValueError, match='matches nothing'):
            filter_config_to_s3_filters(config)

    @pytest.mark.parametrize('condition', [FilterCondition.AND, FilterCondition.OR])
    def test_empty_filter_group_is_omitted_from_query_request(self, condition):
        client = MagicMock()
        client.query_vectors.return_value = {'vectors': []}
        config = FilterConfig(source_filters=MetadataFilters(
            filters=[
                MetadataFilters(filters=[], condition=FilterCondition.AND),
            ],
            condition=condition,
        ))

        search_vectors(
            client,
            bucket_name='bucket',
            index_name='index',
            query_vector=[0.1, 0.2],
            metadata_filters=filter_config_to_s3_filters(config),
        )

        assert 'filter' not in client.query_vectors.call_args.kwargs


class TestTopKWithMatchNothingFilter:
    """S3 Vectors has no always-false filter, so top_k skips the query instead."""

    def _index(self):
        return svi.S3VectorIndex.model_construct(
            index_name='chunk',
            bucket_name='bucket',
            prefix=None,
            kms_key_arn=None,
            embed_model=MagicMock(),
            dimensions=3,
            tenant_id=TenantId(),
            initialized=True,
        )

    def _top_k(self, filter_config):
        index = self._index()
        client = MagicMock()
        bundle = QueryBundle(query_str='q', embedding=[0.1, 0.2, 0.3])

        with patch.object(svi.S3VectorIndex, 'client', new_callable=PropertyMock, return_value=client):
            with patch.object(svi, 'to_embedded_query', return_value=bundle):
                results = index.top_k(bundle, top_k=5, filter_config=filter_config)

        return results, client

    def test_empty_or_group_returns_no_results_without_querying(self):
        config = FilterConfig(source_filters=MetadataFilters(
            filters=[], condition=FilterCondition.OR,
        ))

        results, client = self._top_k(config)

        assert results == []
        assert not client.query_vectors.called

    def test_empty_or_group_inside_an_and_returns_no_results_without_querying(self):
        config = FilterConfig(source_filters=MetadataFilters(
            filters=[
                _eq('category', 'tech'),
                MetadataFilters(filters=[], condition=FilterCondition.OR),
            ],
            condition=FilterCondition.AND,
        ))

        results, client = self._top_k(config)

        assert results == []
        assert not client.query_vectors.called

    def test_empty_and_group_still_queries_without_a_filter(self):
        config = FilterConfig(source_filters=MetadataFilters(
            filters=[], condition=FilterCondition.AND,
        ))

        _, client = self._top_k(config)

        assert client.query_vectors.called
        assert 'filter' not in client.query_vectors.call_args.kwargs

    def test_ordinary_filter_still_reaches_the_query(self):
        config = FilterConfig(source_filters=MetadataFilters(
            filters=[_eq('category', 'tech')], condition=FilterCondition.AND,
        ))

        _, client = self._top_k(config)

        assert client.query_vectors.call_args.kwargs['filter'] == {
            '$and': [{'source.metadata.category': {'$eq': 'tech'}}]
        }


class TestNodeToS3Vector:
    def test_extracts_versioning_into_top_level_keys(self):
        node = TextNode(id_='n1', text='hi', metadata={
            'source': {
                'versioning': {'valid_from': 100, 'valid_to': 200},
                'metadata': {'category': 'tech'},
            },
        })
        result = node_to_s3_vector(node, [0.1, 0.2])
        meta = result['metadata']
        assert meta['source.versioning.valid_from'] == 100
        assert meta['source.versioning.valid_to'] == 200
        assert meta['source.metadata.category'] == 'tech'
        assert result['key'] == 'n1'
        assert result['data']['float32'] == [0.1, 0.2]

    def test_missing_versioning_uses_default_bounds(self):
        result = _node_to_s3_vector('id', 'text', [0.0], {})
        meta = result['metadata']
        # Default valid_from is TIMESTAMP_LOWER_BOUND, valid_to is TIMESTAMP_UPPER_BOUND.
        assert isinstance(meta['source.versioning.valid_from'], int)
        assert isinstance(meta['source.versioning.valid_to'], int)


class TestS3VectorToDict:
    def test_round_trip_recovers_versioning_and_metadata(self):
        node = TextNode(id_='n1', text='hi', metadata={
            'source': {
                'versioning': {'valid_from': 100, 'valid_to': 200},
                'metadata': {'category': 'tech'},
            },
        })
        s3 = node_to_s3_vector(node, [0.1, 0.2])
        out = s3_vector_to_dict(s3)
        assert out['id'] == 'n1'
        assert out['embedding'] == [0.1, 0.2]
        assert out['source']['versioning']['valid_from'] == 100
        assert out['source']['metadata']['category'] == 'tech'

    def test_handles_missing_metadata_key(self):
        s3 = {'key': 'n1', 'data': {}, 'metadata': {}}
        out = s3_vector_to_dict(s3)
        assert out['id'] == 'n1'
        assert out['source']['metadata'] == {}


class TestValidateMetadataLimits:
    def test_non_dict_raises_type_error(self):
        with pytest.raises(TypeError):
            validate_metadata_limits([], max_tags=50, vector_id='n1')

    def test_under_limit_passes(self):
        validate_metadata_limits({'k': 'v'}, max_tags=50, vector_id='n1')

    def test_over_limit_raises_value_error(self):
        meta = {f'k{i}': i for i in range(60)}
        with pytest.raises(ValueError):
            validate_metadata_limits(meta, max_tags=50, vector_id='n1')


def _client_error(code, operation='GetVectorBucket'):
    return ClientError({'Error': {'Code': code, 'Message': code}}, operation)


class TestCheckVectorBucket:
    """The toolkit creates indexes, not vector buckets."""

    def test_existing_bucket_returns_true(self):
        client = MagicMock()

        assert check_vector_bucket(client, 'my-bucket') is True
        client.get_vector_bucket.assert_called_once_with(vectorBucketName='my-bucket')

    def test_missing_bucket_raises_configuration_error_naming_the_bucket(self):
        client = MagicMock()
        client.get_vector_bucket.side_effect = _client_error('NotFoundException')

        with pytest.raises(ConfigurationError) as e:
            check_vector_bucket(client, 'my-bucket')

        message = str(e.value)
        assert "S3 vector bucket 'my-bucket' does not exist" in message
        assert 'aws s3vectors create-vector-bucket --vector-bucket-name my-bucket' in message
        assert 'not writeable' not in message
        client.create_vector_bucket.assert_not_called()

    def test_missing_bucket_error_names_the_client_region(self):
        client = MagicMock()
        client.meta.region_name = 'eu-west-1'
        client.get_vector_bucket.side_effect = _client_error('NotFoundException')

        with pytest.raises(ConfigurationError, match="does not exist in region 'eu-west-1'"):
            check_vector_bucket(client, 'my-bucket')

    def test_other_client_errors_propagate_unchanged(self):
        client = MagicMock()
        client.get_vector_bucket.side_effect = _client_error('AccessDeniedException')

        with pytest.raises(ClientError) as e:
            check_vector_bucket(client, 'my-bucket')

        assert e.value.response['Error']['Code'] == 'AccessDeniedException'


class TestClientInitialization:
    """`client` hands out a client only once the bucket and index check passed."""

    def _index(self):
        return svi.S3VectorIndex.model_construct(
            index_name='chunk',
            bucket_name='my-bucket',
            prefix=None,
            kms_key_arn=None,
            embed_model=MagicMock(),
            dimensions=3,
            tenant_id=TenantId(),
            initialized=False,
            writeable=True,
        )

    def _config(self, client):
        config = MagicMock()
        config.session.client.return_value = client
        return patch.object(svi, 'GraphRAGConfig', config)

    def test_missing_bucket_raises_on_every_access(self):
        index = self._index()
        client = MagicMock()
        client.get_vector_bucket.side_effect = _client_error('NotFoundException')

        with self._config(client):
            for _ in range(2):
                with pytest.raises(ConfigurationError, match="'my-bucket' does not exist"):
                    index.client

        assert client.get_vector_bucket.call_count == 2
        assert index.initialized is False
        client.create_index.assert_not_called()

    def test_existing_bucket_and_index_initializes_once(self):
        index = self._index()
        client = MagicMock()

        with self._config(client) as config:
            assert index.client is client
            assert index.client is client

        assert index.initialized is True
        assert config.session.client.call_count == 1
        client.get_vector_bucket.assert_called_once_with(vectorBucketName='my-bucket')
        client.get_index.assert_called_once_with(vectorBucketName='my-bucket', indexName='chunk')
