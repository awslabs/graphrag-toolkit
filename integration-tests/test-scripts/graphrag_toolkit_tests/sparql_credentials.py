# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Check the installed SPARQL graph store package for credential handling on the
test notebook: a warning for credentials sent over plain HTTP, and masked secrets
in repr() and model_dump(). The stores are only constructed, so no SPARQL
endpoint is needed.
"""

import logging
import unittest
from typing import Dict, Any

from graphrag_toolkit.lexical_graph.storage import GraphStoreFactory
from graphrag_toolkit_contrib.lexical_graph.storage.graph.sparql import SPARQLGraphStoreFactory

from graphrag_toolkit_tests.integration_test_base import IntegrationTestBase
from graphrag_toolkit_tests.integration_test_handler import IntegrationTestHandler

STORE_LOGGER = 'graphrag_toolkit_contrib.lexical_graph.storage.graph.sparql.sparql_graph_store'
API_KEY = 'integ-api-key-secret'
URL_TOKEN = 'integ-url-token-secret'


class _CapturedRecords(logging.Handler):

    def __init__(self):
        super().__init__(level=logging.WARNING)
        self.messages = []

    def emit(self, record):
        self.messages.append(record.getMessage())


def _create_store(endpoint:str, **kwargs):
    handler = _CapturedRecords()
    store_logger = logging.getLogger(STORE_LOGGER)
    store_logger.addHandler(handler)
    try:
        store = GraphStoreFactory.for_graph_store(endpoint, graph_store_type='sparql', **kwargs)
    finally:
        store_logger.removeHandler(handler)
    return store, [message for message in handler.messages if 'plain HTTP' in message]


class SPARQLCredentialSafety(IntegrationTestBase):

    @property
    def description(self):
        return 'Warn on SPARQL credentials sent over plain HTTP and mask them in repr and dumps'

    def _run_test(self, handler:IntegrationTestHandler, params:Dict[str, Any]):

        GraphStoreFactory.register(SPARQLGraphStoreFactory)

        plain_http_store, plain_http_warnings = _create_store(
            'http://sparql.example.test/query',
            update_endpoint=f'http://{URL_TOKEN}@sparql.example.test/update',
            headers={'X-Api-Key': API_KEY, 'Accept-Language': 'en'},
        )
        _, https_warnings = _create_store(
            'https://sparql.example.test/query',
            headers={'X-Api-Key': API_KEY},
        )

        dumped = plain_http_store.model_dump()
        rendered = [repr(plain_http_store), str(plain_http_store), plain_http_store.model_dump_json()]

        handler.add_output('plain_http_warnings', plain_http_warnings)

        class SPARQLCredentialSafetyAssertions(unittest.TestCase):

            def test_plain_http_credentials_log_one_warning_without_the_secret(self):
                """Credentials sent to a plain-HTTP endpoint must log one warning that names the host and not the secret"""
                self.assertEqual(len(plain_http_warnings), 1)
                self.assertIn('sparql.example.test', plain_http_warnings[0])
                self.assertNotIn(API_KEY, plain_http_warnings[0])
                self.assertNotIn(URL_TOKEN, plain_http_warnings[0])

            def test_https_credentials_log_no_warning(self):
                """Credentials sent to an HTTPS endpoint must not log the plain-HTTP warning"""
                self.assertEqual(https_warnings, [])

            def test_secrets_are_masked_in_repr_and_dumps(self):
                """repr(), str() and model_dump() must not contain the API key or the URL token"""
                self.assertEqual(dumped['headers'], {'X-Api-Key': '**********', 'Accept-Language': 'en'})
                self.assertEqual(dumped['update_endpoint'], 'http://**********@sparql.example.test/update')
                for text in rendered:
                    self.assertNotIn(API_KEY, text)
                    self.assertNotIn(URL_TOKEN, text)

            def test_store_keeps_the_real_secrets_for_requests(self):
                """Masking must leave the stored header and endpoint values unchanged"""
                self.assertEqual(plain_http_store.headers['X-Api-Key'], API_KEY)
                self.assertEqual(plain_http_store.update_endpoint, f'http://{URL_TOKEN}@sparql.example.test/update')

        handler.run_assertions(SPARQLCredentialSafetyAssertions)
