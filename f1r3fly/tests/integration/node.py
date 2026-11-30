"""What integration tests share: the standalone node's identity and endpoints."""

from dataclasses import dataclass
from pathlib import Path

from f1r3fly.client import F1r3flyClient
from f1r3fly.crypto import PrivateKey

RESOURCES = Path(__file__).parent / "resources"

#: system-integration's standalone bootstrap test key; the standalone genesis
#: bonds it and funds its vault. A published test key, never a real one.
BOOTSTRAP_KEY = PrivateKey.from_hex(
    "5f668a7ee96d944a4494cc947e4005e172d7ab3461ee5538f1f2a45a835e9657"
)
SHARD_ID = "root"
HOST = "127.0.0.1"


@dataclass(frozen=True)
class StandaloneNode:
    host: str
    grpc_external: int
    grpc_internal: int
    http: int
    log_path: Path

    def client(self) -> F1r3flyClient:
        return F1r3flyClient(self.host, self.grpc_external)
