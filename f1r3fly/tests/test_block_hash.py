"""Block hash and commitment against f1r3node-rust, protocol 1 and protocol 7.

The golden hashes are the node's own (``merkle_block_hash_tests`` in
``casper/src/rust/util/proto_util.rs``); the blocks under
``resources/blocks/`` were produced by nodes: protocol 1 blocks from node
``dev`` and a protocol 7 block with a v6 body from f1r3node-rust PR #1118.
``resources/blocks/SOURCE`` names the node revisions.
"""

import os
from typing import List

import pytest

from f1r3fly.crypto import (
    block_commitment,
    commitment_hash,
    gen_block_hash_from_block,
)
from f1r3fly.pb.CasperMessage_pb2 import (
    AttestationProto,
    BlockCommitmentProto,
    BlockMessageProto,
    BondProto,
    JustificationProto,
    ProcessedSystemDeployProto,
    RejectedDeployProto,
    SlashSystemDeployDataProto,
    SystemDeployDataProto,
    V6BodyProto,
)

BLOCKS_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "resources", "blocks")


def _empty_block() -> BlockMessageProto:
    """The node's ``empty_block()`` test fixture."""
    block = BlockMessageProto(
        sender=bytes(33),
        sigAlgorithm="secp256k1",
        shardId="test-shard",
    )
    block.header.timestamp = 1_700_000_000_000
    block.header.version = 1
    block.body.state.preStateHash = bytes(32)
    block.body.state.postStateHash = bytes(32)
    return block


def _slash_system_deploy(seed: int) -> ProcessedSystemDeployProto:
    """The node's ``processed_system_deploy_slash(seed)`` test fixture."""

    def commitment(nonce: int) -> BlockCommitmentProto:
        block = _empty_block()
        block.seqNum = seed
        block.extraBytes = bytes([nonce])
        return block_commitment(block)

    return ProcessedSystemDeployProto(
        systemDeploy=SystemDeployDataProto(
            slashSystemDeploy=SlashSystemDeployDataProto(
                issuerPublicKey=bytes([seed]) * 33,
                first=commitment(0),
                second=commitment(1),
            ),
        ),
    )


def _populated_block() -> BlockMessageProto:
    """The node's ``populated_block()``: every field the hash commits to set."""
    block = _empty_block()
    block.header.parentsHashList.extend([bytes([1]) * 32, bytes([2]) * 32])
    block.header.extraBytes = bytes([3]) * 4
    block.header.chainId = bytes([4]) * 32
    state = block.body.state
    state.preStateHash = bytes([5]) * 32
    state.postStateHash = bytes([6]) * 32
    state.bonds.append(BondProto(validator=bytes([7]) * 65, stake=(100).to_bytes(32, "big")))
    state.blockNumber = 42
    block.body.rejectedDeploys.append(
        RejectedDeployProto(sig=bytes([8]) * 64, duplicate=True, carrier=bytes([9]) * 32)
    )
    block.body.appliedFromScope.append(bytes([10]) * 64)
    block.body.mergeBase = bytes([11]) * 32
    block.body.extraBytes = bytes([12]) * 4
    block.body.systemDeploys.append(_slash_system_deploy(13))
    block.sender = bytes([14]) * 65
    block.seqNum = 7
    block.extraBytes = bytes([15]) * 4
    block.justifications.append(
        JustificationProto(validator=bytes([16]) * 65, latestBlockHash=bytes([17]) * 32)
    )
    return block


def test_empty_block_matches_node_golden_hash() -> None:
    assert gen_block_hash_from_block(_empty_block()).hex() == (
        "602ea568b611a2a16415363ffd358f08afa358a231094bce24b755e8a6f631f2"
    )


def test_populated_block_matches_node_golden_hash() -> None:
    assert gen_block_hash_from_block(_populated_block()).hex() == (
        "32d5b2c9339bb446ea23c20cde55b24873ef5f03866a2545fbd8ad5ac7e38b03"
    )


def test_hash_ignores_block_hash_and_signature() -> None:
    block = _populated_block()
    before = gen_block_hash_from_block(block)
    block.blockHash = b"\x01" * 32
    block.sig = b"\x02" * 64
    assert gen_block_hash_from_block(block) == before


def test_commitment_carries_signature_but_hash_ignores_it() -> None:
    block = _populated_block()
    block.sig = b"\x02" * 64
    commitment = block_commitment(block)
    assert commitment.sig == block.sig
    assert commitment_hash(commitment) == gen_block_hash_from_block(block)


def test_commitment_hash_survives_the_wire() -> None:
    commitment = block_commitment(_populated_block())
    wire = BlockCommitmentProto.FromString(commitment.SerializeToString())
    assert commitment_hash(wire) == commitment_hash(commitment)


@pytest.mark.parametrize("field", ["chainId", "extraBytes"])
def test_hash_commits_to_header_fields(field: str) -> None:
    block = _populated_block()
    before = gen_block_hash_from_block(block)
    setattr(block.header, field, b"\xff")
    assert gen_block_hash_from_block(block) != before


def _attested(*records: bytes) -> BlockMessageProto:
    block = _empty_block()
    block.body.v6.CopyFrom(
        V6BodyProto(
            attestation=AttestationProto(blockHash=b"E", root=b"r"),
            records=list(records),
        )
    )
    return block


def test_v6_body_is_part_of_the_block_hash() -> None:
    """The node's ``the_v6_body_is_part_of_the_block_hash``."""
    legacy = _empty_block()
    empty_v6 = _empty_block()
    empty_v6.body.v6.SetInParent()
    one = _attested(b"record-1")
    other = _attested(b"record-2")
    assert gen_block_hash_from_block(legacy) != gen_block_hash_from_block(empty_v6)
    assert gen_block_hash_from_block(empty_v6) != gen_block_hash_from_block(one)
    assert gen_block_hash_from_block(one) != gen_block_hash_from_block(other)
    commitment = block_commitment(one)
    assert commitment.HasField("v6")
    wire = BlockCommitmentProto.FromString(commitment.SerializeToString())
    assert wire == commitment
    assert commitment_hash(wire) == gen_block_hash_from_block(one)


def test_block_without_v6_body_hashes_as_before() -> None:
    commitment = block_commitment(_empty_block())
    assert not commitment.HasField("v6")


def test_commitment_hash_rejects_short_roots() -> None:
    commitment = block_commitment(_empty_block())
    commitment.bondsRoot = b"\x00" * 31
    with pytest.raises(ValueError, match="bondsRoot"):
        commitment_hash(commitment)


def _node_blocks() -> List[str]:
    if not os.path.isdir(BLOCKS_DIR):
        return []
    return sorted(name[:-4] for name in os.listdir(BLOCKS_DIR) if name.endswith(".bin"))


def _load(name: str) -> BlockMessageProto:
    with open(os.path.join(BLOCKS_DIR, f"{name}.bin"), "rb") as f:
        return BlockMessageProto.FromString(f.read())


def test_node_fixtures_are_present() -> None:
    names = _node_blocks()
    assert names, "no node-produced block fixtures"
    assert any(_slashes(_load(n)) for n in names), "no fixture carries a slash"
    assert any(_load(n).body.HasField("v6") for n in names), "no fixture carries a v6 body"
    assert any(not _load(n).body.HasField("v6") for n in names), "no protocol 1 fixture"


@pytest.mark.parametrize("name", _node_blocks())
def test_node_block_hash(name: str) -> None:
    block = _load(name)
    assert gen_block_hash_from_block(block) == block.blockHash


@pytest.mark.parametrize("name", _node_blocks())
def test_node_block_commitment_hashes_to_block_hash(name: str) -> None:
    block = _load(name)
    commitment = BlockCommitmentProto.FromString(block_commitment(block).SerializeToString())
    assert commitment_hash(commitment) == block.blockHash


def _slashes(block: BlockMessageProto) -> List[SlashSystemDeployDataProto]:
    return [
        d.systemDeploy.slashSystemDeploy
        for d in block.body.systemDeploys
        if d.systemDeploy.WhichOneof("systemDeploy") == "slashSystemDeploy"
    ]


@pytest.mark.parametrize("name", [n for n in _node_blocks() if _slashes(_load(n))])
def test_node_slash_evidence_round_trips(name: str) -> None:
    for slash in _slashes(_load(name)):
        first = commitment_hash(slash.first)
        second = commitment_hash(slash.second)
        assert first < second, "evidence must be ordered by block hash"
        for c in (slash.first, slash.second):
            again = BlockCommitmentProto.FromString(c.SerializeToString())
            assert again == c
            assert commitment_hash(again) == commitment_hash(c)
        assert slash.first.sender == slash.second.sender
        assert slash.first.seqNum == slash.second.seqNum
