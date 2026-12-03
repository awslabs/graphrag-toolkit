# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0


def pytest_configure(config):
    """Register the integration marker for a run that collects this package."""
    config.addinivalue_line(
        'markers',
        'integration: needs a live HydraDB; skipped when HYDRADB_URL is unset',
    )
