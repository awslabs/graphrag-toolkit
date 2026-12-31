# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

import os
import re

# An allowlist (vs blocking specific separators) closes URL-encoding, Unicode,
# and double-encoding bypasses in one check. IdGenerator ids
# (aws::<hex>:<hex>:<hex>, optional tenant segment) fit.
#
# The colon is allowed because those ids carry it. It leaves one residual risk on
# Windows: ntpath.join reads a single-letter-plus-colon segment as a drive
# reference, so 'd:x' would resolve against that drive rather than the sink
# directory. Reaching it needs a caller-supplied id (generated ids start 'aws'),
# on Windows, with no filename_sanitizer - windows_safe_filename rewrites colons.
_ID_SEGMENT_PATTERN = re.compile(r'[A-Za-z0-9:._-]+')

_IS_WINDOWS = os.name == 'nt'


def validate_id_segment(value:str, name:str) -> None:
    """
    Reject an id that would not stay inside the path or key segment it names.

    Callers join ids onto a prepared directory or a collection prefix, so an id
    holding a separator opens a new segment and a climbing id lands anywhere.
    Every id-to-path sink, new ones included, has to call this before it joins.
    IdRewriter runs the same check on an ``aws:`` id it keeps, but ids can reach a
    sink without passing through IdRewriter, such as documents read back from a
    store.
    """
    if not value or not value.strip():
        raise ValueError(f'{name} must be a non-empty string.')
    if value.strip() in ('.', '..'):
        raise ValueError(f'{name} must not name a directory: {value!r}')
    if not _ID_SEGMENT_PATTERN.fullmatch(value):
        raise ValueError(
            f'{name} contains invalid characters (allowed: alphanumeric, colon, '
            f'period, underscore, hyphen): {value!r}'
        )


def windows_safe_filename(name: str) -> str:
    """Sanitize a filename for Windows compatibility by replacing :: with __ and : with _."""
    return name.replace('::', '__').replace(':', '_')


def id_to_local_filename(value:str, name:str) -> str:
    """
    Validate an id and return the name of the local file that stands for it.

    Generated ids contain colons, which Windows does not allow in file names, so
    they are replaced there. Other platforms use the id as it is, which keeps
    checkpoints written by earlier versions valid. Every reader and writer of such
    a file has to get its name here. Do not use this for S3 keys, which have to be
    the same on every platform.

    The replacement does not round-trip. An underscore is allowed in an id, so on
    Windows ``aws::a:b`` and ``aws__a_b`` both become ``aws__a_b`` and would share
    one file. Generated ids are hex segments, so reaching this needs a
    caller-supplied id.
    """
    validate_id_segment(value, name)
    return windows_safe_filename(value) if _IS_WINDOWS else value
