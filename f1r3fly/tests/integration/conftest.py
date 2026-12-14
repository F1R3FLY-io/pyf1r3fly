"""Integration tier: tests against a live node that this conftest starts.

The node runs as a host subprocess, the way system-integration's subprocess
provider starts a standalone node. Set ``F1R3FLY_NODE_BINARY`` to a built
f1r3node-rust ``node`` binary. Every test in this directory is marked
``integration``; the default ``pytest`` run deselects it (see ``addopts`` in
``pyproject.toml``), so run this tier with::

    F1R3FLY_NODE_BINARY=/path/to/node pytest -m integration f1r3fly/tests/integration

Optional environment:

- ``F1R3FLY_NODE_CONF``: node config file; default ``resources/standalone-dev.conf``.
- ``F1R3FLY_NODE_STARTUP_TIMEOUT``: seconds to wait for the node; default 180.
"""

import os
import socket
import subprocess
import time
from pathlib import Path
from typing import Iterator, List

import pytest

from .node import BOOTSTRAP_KEY, HOST, RESOURCES, StandaloneNode


@pytest.hookimpl(tryfirst=True)  # before `-m` deselection reads the markers
def pytest_collection_modifyitems(items: List[pytest.Item]) -> None:
    here = Path(__file__).parent
    for item in items:
        if here in Path(str(item.fspath)).parents:
            item.add_marker(pytest.mark.integration)


def _free_ports(count: int) -> List[int]:
    sockets = []
    try:
        for _ in range(count):
            s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            s.bind((HOST, 0))
            sockets.append(s)
        return [s.getsockname()[1] for s in sockets]
    finally:
        for s in sockets:
            s.close()


def _log_tail(path: Path, lines: int = 40) -> str:
    try:
        return "\n".join(path.read_text(errors="replace").splitlines()[-lines:])
    except OSError:
        return "(no node log)"


def _wait_ready(node: StandaloneNode, process: subprocess.Popen, timeout: float) -> None:
    deadline = time.monotonic() + timeout
    last_error: Exception = TimeoutError("no attempt made")
    while time.monotonic() < deadline:
        if process.poll() is not None:
            raise RuntimeError(
                f"node exited with code {process.returncode} during startup:\n"
                f"{_log_tail(node.log_path)}"
            )
        try:
            with node.client() as client:
                client.last_finalized_block()
            return
        except Exception as error:  # noqa: BLE001 — any failure means not ready yet
            last_error = error
        time.sleep(2)
    raise TimeoutError(
        f"node not ready after {timeout:.0f}s (last error: {last_error}):\n"
        f"{_log_tail(node.log_path)}"
    )


@pytest.fixture(scope="session")
def standalone_node(tmp_path_factory: pytest.TempPathFactory) -> Iterator[StandaloneNode]:
    binary = os.environ.get("F1R3FLY_NODE_BINARY")
    if not binary or not os.access(binary, os.X_OK):
        # A failure, not a skip: a selected integration test that cannot run
        # must not pass as skipped.
        pytest.fail(
            "F1R3FLY_NODE_BINARY must name an executable f1r3node-rust node binary "
            f"(got {binary!r})",
            pytrace=False,
        )
    conf = os.environ.get("F1R3FLY_NODE_CONF", str(RESOURCES / "standalone-dev.conf"))
    timeout = float(os.environ.get("F1R3FLY_NODE_STARTUP_TIMEOUT", "180"))

    root = tmp_path_factory.mktemp("standalone")
    protocol, discovery, grpc_ext, grpc_int, http, admin = _free_ports(6)
    node = StandaloneNode(HOST, grpc_ext, grpc_int, http, root / "node.log")
    cmd = [
        binary,
        "run",
        "--config-file",
        conf,
        "--data-dir",
        str(root / "data"),
        "--host",
        HOST,
        "--protocol-port",
        str(protocol),
        "--discovery-port",
        str(discovery),
        "--api-port-grpc-external",
        str(grpc_ext),
        "--api-port-grpc-internal",
        str(grpc_int),
        "--api-port-http",
        str(http),
        "--api-port-admin-http",
        str(admin),
        "-s",
        f"--validator-private-key={BOOTSTRAP_KEY.to_hex()}",
        "--allow-private-addresses",
        f"--bonds-file={RESOURCES / 'standalone-bonds.txt'}",
        f"--wallets-file={RESOURCES / 'standalone-wallets.txt'}",
    ]
    env = dict(os.environ)
    env.setdefault("OPENAI_ENABLED", "false")
    env["SIGNING_RECORD_PATH"] = str(root / "signing" / "record")
    with open(node.log_path, "wb") as log:
        process = subprocess.Popen(cmd, stdout=log, stderr=subprocess.STDOUT, env=env)
    try:
        _wait_ready(node, process, timeout)
        yield node
    finally:
        process.terminate()
        try:
            process.wait(timeout=30)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()
