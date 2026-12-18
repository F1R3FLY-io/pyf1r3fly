"""Block hash, commitment and slash evidence against f1r3node-rust.

The golden hashes are the node's own (``merkle_block_hash_tests`` in
``casper/src/rust/util/proto_util.rs``); the blocks under
``resources/blocks/`` were produced by a node. ``resources/blocks/SOURCE``
names the node revision. The v6 body tests are synthetic: no node that hashes
with scheme v4 produces a v6 body yet.
"""

import os
from typing import List

import pytest

from f1r3fly.crypto import (
    _EVIDENCE_KINDS,
    _LEAF_STATEMENT_KINDS,
    _STATEMENT_KINDS,
    _hash_leaf,
    _justification_leaf,
    _justifications_root_of,
    _kind_root,
    _merkle_path,
    _merkle_root,
    blake2b_32,
    block_commitment,
    commitment_hash,
    equivocation_slash,
    evidence_link,
    gen_block_hash_from_block,
)
from f1r3fly.pb.CasperMessage_pb2 import (
    AttestationProto,
    BlockCommitmentProto,
    BlockMessageProto,
    BondProto,
    CommitteeHandoffProto,
    FinalizedFloorProto,
    JustificationProto,
    ProcessedSystemDeployProto,
    RejectedDeployProto,
    SlashSystemDeployDataProto,
    StatementProto,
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


def _linked_block(sender: bytes) -> BlockMessageProto:
    """The node's ``linked_block(sender)``: a block naming its previous block."""
    block = _empty_block()
    block.justifications.append(JustificationProto(validator=sender, latestBlockHash=bytes(32)))
    block.sender = sender
    return block


def _slash_system_deploy(seed: int) -> ProcessedSystemDeployProto:
    """The node's ``processed_system_deploy_slash(seed)`` test fixture: its
    evidence keeps the order the node's ``evidence_in_order`` is given."""

    def block(nonce: int) -> BlockMessageProto:
        b = _linked_block(b"")
        b.seqNum = seed
        b.extraBytes = bytes([nonce])
        return b

    first, second = block(0), block(1)
    return ProcessedSystemDeployProto(
        systemDeploy=SystemDeployDataProto(
            slashSystemDeploy=SlashSystemDeployDataProto(
                issuerPublicKey=bytes([seed]) * 33,
                first=block_commitment(first),
                second=block_commitment(second),
                firstLink=evidence_link(first),
                secondLink=evidence_link(second),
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
    block.body.statements.append(_handoff(19))
    block.body.state.floor.CopyFrom(
        FinalizedFloorProto(
            floorHash=bytes([21]) * 32,
            floorNumber=40,
            frontierHash=bytes([22]) * 32,
            frontierNumber=39,
        )
    )
    return block


def _handoff(root_byte: int) -> StatementProto:
    return StatementProto(
        committeeHandoff=CommitteeHandoffProto(epoch=18, committeeRoot=bytes([root_byte]) * 32)
    )


def test_empty_block_matches_node_golden_hash() -> None:
    assert gen_block_hash_from_block(_empty_block()).hex() == (
        "0ab9ef838084011aea085623f944d03c1f9114fb8deb8365b652e08a0adcdffe"
    )


def test_populated_block_matches_node_golden_hash() -> None:
    assert gen_block_hash_from_block(_populated_block()).hex() == (
        "9a1f87b5fa2f4a3b705a5c52b555ba2014baa98ec86f3bf0273b96d17d57c096"
    )


def test_the_block_hash_commits_to_its_floor_and_its_statements() -> None:
    """The node's ``the_block_hash_commits_to_its_floor_and_its_statements``."""
    block = _populated_block()
    other_frontier = BlockMessageProto()
    other_frontier.CopyFrom(block)
    other_frontier.body.state.floor.frontierNumber = 40
    no_floor = BlockMessageProto()
    no_floor.CopyFrom(block)
    no_floor.body.state.ClearField("floor")
    other_root = BlockMessageProto()
    other_root.CopyFrom(block)
    other_root.body.statements[0].CopyFrom(_handoff(20))
    no_statements = BlockMessageProto()
    no_statements.CopyFrom(block)
    no_statements.body.ClearField("statements")
    for changed in (other_frontier, no_floor, other_root, no_statements):
        assert gen_block_hash_from_block(changed) != gen_block_hash_from_block(block)
    assert commitment_hash(block_commitment(block)) == gen_block_hash_from_block(block)


def _walk(leaf: bytes, path) -> bytes:
    for step in path:
        pair = leaf + step.sibling if step.siblingIsRight else step.sibling + leaf
        leaf = blake2b_32(b"\x01" + pair).digest()
    return leaf


@pytest.mark.parametrize("count", [1, 2, 3, 5, 8])
def test_merkle_path_leads_every_leaf_to_the_root(count: int) -> None:
    leaves = [blake2b_32(bytes([i])).digest() for i in range(count)]
    for index, leaf in enumerate(leaves):
        assert _walk(leaf, _merkle_path(leaves, index)) == _merkle_root(leaves)


def _linked_previous(link, commitment: BlockCommitmentProto) -> bytes:
    """The node's ``linked_previous``: the previous block ``link`` shows for
    the block ``commitment`` commits, asserting every check the node makes."""
    entry = link.previous
    assert (
        _justifications_root_of(link.justificationCount, link.justificationsTree)
        == commitment.justificationsRoot
    )
    assert entry.justification.validator == commitment.sender
    assert entry.index < link.justificationCount
    assert _walk(_justification_leaf(entry.justification), entry.path) == link.justificationsTree
    assert _linked_statements_root(link) == commitment.statementsRoot
    return entry.justification.latestBlockHash


def _linked_statements_root(link) -> bytes:
    """The node's ``linked_statements_root``: the root of each kind the link
    carries from its statements, and of each other kind from its withheld
    roots, in kind order."""
    assert all(s.WhichOneof("statement") in _EVIDENCE_KINDS for s in link.statements)
    withheld = iter(link.withheldRoots)
    roots = [
        _kind_root(link.statements, kind) if kind in _EVIDENCE_KINDS else next(withheld)
        for kind in _STATEMENT_KINDS
    ]
    assert next(withheld, None) is None, "a link withholds a root for every other kind only"
    return _hash_leaf(_LEAF_STATEMENT_KINDS, b"".join(roots))


def test_equivocation_slash_orders_the_blocks_and_links_each() -> None:
    sender = bytes([14]) * 65
    previous = bytes([30]) * 32

    def sibling(nonce: int) -> BlockMessageProto:
        block = _populated_block()
        block.sender = sender
        block.justifications.append(JustificationProto(validator=sender, latestBlockHash=previous))
        block.extraBytes = bytes([nonce])
        return block

    a, b = sibling(1), sibling(2)
    slash = equivocation_slash(a, b, bytes([9]) * 33)
    assert commitment_hash(slash.first) < commitment_hash(slash.second)
    assert {commitment_hash(slash.first), commitment_hash(slash.second)} == {
        gen_block_hash_from_block(a),
        gen_block_hash_from_block(b),
    }
    assert _linked_previous(slash.firstLink, slash.first) == previous
    assert _linked_previous(slash.secondLink, slash.second) == previous


def test_a_block_that_does_not_name_its_sender_has_no_link() -> None:
    assert evidence_link(_populated_block()) is None
    with pytest.raises(ValueError, match="does not name its sender"):
        equivocation_slash(_populated_block(), _populated_block(), bytes(33))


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
    assert any(_load(n).body.state.HasField("floor") for n in names), "no fixture has a floor"
    assert any(
        s.WhichOneof("statement") == "vote" for n in names for s in _load(n).body.statements
    ), "no fixture carries a vote"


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
        assert _linked_previous(slash.firstLink, slash.first) == _linked_previous(
            slash.secondLink, slash.second
        )
