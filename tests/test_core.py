"""Test tap-dbf.

Copyright 2025 Edgar Ramírez-Mondragón.
"""

from __future__ import annotations

from singer_sdk.testing import get_tap_test_class

from tap_dbf.tap import TapDBF

from .fixture_runner import get_tap_test_class_from_fixture

TestTapDBF = get_tap_test_class(
    TapDBF,
    config={
        "path": "/files/*.dbf",
        "fs_root": "file://tests/data",
        "ignore_missing_memofile": True,
    },
)

TestTapDBFNoRoot = get_tap_test_class(
    TapDBF,
    config={
        "path": "tests/data/files/*.dbf",
        "ignore_missing_memofile": True,
    },
)

# The remote servers serve the same files, so discover streams from local disk.
LOCAL_CONFIG = {
    "path": "tests/data/files/*.dbf",
    "ignore_missing_memofile": True,
}

TestTapDBFSFTP = get_tap_test_class_from_fixture(
    TapDBF,
    config_fixture="sftp_config",
    discovery_config=LOCAL_CONFIG,
)

TestTapDBFFTP = get_tap_test_class_from_fixture(
    TapDBF,
    config_fixture="ftp_config",
    discovery_config=LOCAL_CONFIG,
)
