"""Pytest configuration for the tap-dbf tests.

Copyright 2024 Edgar Ramírez-Mondragón.
"""

from __future__ import annotations

import threading
import typing as t
from pathlib import Path

import pytest
from pyftpdlib.authorizers import DummyAuthorizer
from pyftpdlib.handlers import FTPHandler
from pyftpdlib.servers import FTPServer
from testcontainers.core.container import DockerContainer
from testcontainers.core.wait_strategies import LogMessageWaitStrategy

if t.TYPE_CHECKING:
    from collections.abc import Generator

DATA_DIR = Path(__file__).parent / "data"

SFTP_IMAGE = (
    "atmoz/sftp@sha256:c5fb9e4beb8b7054a4c0b65c5e11df47cc20da95ad6002e88aecff62bab06372"
)
SFTP_PORT = 22
SFTP_USER = "tap"
SFTP_PASSWORD = "secret"  # ruff: ignore[hardcoded-password-string]

FTP_USER = "tap"
FTP_PASSWORD = "secret"  # ruff: ignore[hardcoded-password-string]


@pytest.fixture(scope="session")
def sftp_server() -> Generator[DockerContainer]:
    """Run an SFTP server container serving the test data.

    Yields:
        The running container.
    """
    container = (
        DockerContainer(SFTP_IMAGE)
        .with_command(f"{SFTP_USER}:{SFTP_PASSWORD}")
        .with_exposed_ports(SFTP_PORT)
        .with_volume_mapping(
            str(DATA_DIR / "files"),
            f"/home/{SFTP_USER}/files",
            mode="ro",
        )
        .waiting_for(LogMessageWaitStrategy("Server listening on 0.0.0.0"))
    )
    with container:
        yield container


@pytest.fixture(scope="session")
def sftp_config(sftp_server: DockerContainer) -> dict[str, t.Any]:
    """Tap config pointing at the SFTP server.

    Returns:
        The tap config.
    """
    host = sftp_server.get_container_host_ip()
    port = sftp_server.get_exposed_port(SFTP_PORT)
    return {
        "path": "/files/*.dbf",
        "fs_root": f"sftp://{host}:{port}",
        "ignore_missing_memofile": True,
        "sftp": {"username": SFTP_USER, "password": SFTP_PASSWORD},
    }


@pytest.fixture(scope="session")
def ftp_server() -> Generator[FTPServer]:
    """Run an in-process FTP server serving the test data.

    Yields:
        The running server.
    """
    authorizer = DummyAuthorizer()
    authorizer.add_user(FTP_USER, FTP_PASSWORD, str(DATA_DIR), perm="elr")

    handler = type("Handler", (FTPHandler,), {"authorizer": authorizer})
    server = FTPServer(("127.0.0.1", 0), handler)
    stop = threading.Event()

    def serve() -> None:
        # Poll so the server is closed from the thread that runs it.
        while not stop.is_set():
            server.serve_forever(timeout=0.1, blocking=False, handle_exit=False)
        server.close_all()

    thread = threading.Thread(target=serve, daemon=True)
    thread.start()
    yield server
    stop.set()
    thread.join(timeout=5)


@pytest.fixture(scope="session")
def ftp_config(ftp_server: FTPServer) -> dict[str, t.Any]:
    """Tap config pointing at the FTP server.

    Returns:
        The tap config.
    """
    host, port = ftp_server.address
    return {
        "path": "/files/*.dbf",
        "fs_root": f"ftp://{host}:{port}",
        "ignore_missing_memofile": True,
        "ftp": {"username": FTP_USER, "password": FTP_PASSWORD},
    }
