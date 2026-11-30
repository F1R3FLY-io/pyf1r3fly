"""The client against a live standalone node (see conftest.py).

Covers the client methods system-integration's test_bridge_admin.py relies on:
deploy, find_deploy, last_finalized_block, get_data_at_deploy_id (with a block
hash) and exploratory_deploy.
"""

import time
from typing import Tuple

import pytest

from .node import BOOTSTRAP_KEY, SHARD_ID, StandaloneNode


def _deploy_and_finalize(node: StandaloneNode, code: str) -> Tuple[str, str, int]:
    """Deploy ``code``, then wait for block inclusion and finalization.

    Returns (deploy_id, block_hash, block_number).
    """
    with node.client() as client:
        lfb = client.last_finalized_block()
        # The client signs the node's minimum price and caps the limit at the
        # node's maxPhloLimit (resolve_deploy_phlo).
        deploy_id = client.deploy(
            BOOTSTRAP_KEY,
            code,
            valid_after_block_no=max(0, lfb.blockInfo.blockNumber - 1),
            shard_id=SHARD_ID,
            default_phlo_limit=1_000_000,
        )

    block_hash = ""
    block_number = 0
    deadline = time.monotonic() + 60
    while not block_hash and time.monotonic() < deadline:
        time.sleep(2)
        try:
            with node.client() as client:
                block = client.find_deploy(deploy_id)
            block_hash, block_number = block.blockHash, block.blockNumber
        except Exception:  # noqa: BLE001 — not in a block yet
            pass
    assert block_hash, f"deploy {deploy_id[:24]} not in a block within 60s"

    deadline = time.monotonic() + 120
    while time.monotonic() < deadline:
        with node.client() as client:
            if client.last_finalized_block().blockInfo.blockNumber >= block_number:
                return deploy_id, block_hash, block_number
        time.sleep(2)
    pytest.fail(f"last finalized block did not reach #{block_number} within 120s")


def test_deploy_find_and_read_data(standalone_node: StandaloneNode) -> None:
    """A deploy that writes to its deployId is found, finalized and read back."""
    deploy_id, block_hash, _ = _deploy_and_finalize(
        standalone_node, "new deployId(`rho:system:deployId`) in { deployId!(42) }"
    )

    with standalone_node.client() as client:
        data = client.get_data_at_deploy_id(deploy_id, block_hash=block_hash)

    assert data is not None, "get_data_at_deploy_id returned None"
    assert any(expr.g_int == 42 for par in data.par for expr in par.exprs), data


def test_exploratory_deploy(standalone_node: StandaloneNode) -> None:
    """A dev-mode standalone node answers exploratory deploys."""
    with standalone_node.client() as client:
        lfb = client.last_finalized_block()
        result = client.exploratory_deploy("new x in { x!(99) }", lfb.blockInfo.blockHash)

    assert any(expr.g_int == 99 for par in result for expr in par.exprs), result
