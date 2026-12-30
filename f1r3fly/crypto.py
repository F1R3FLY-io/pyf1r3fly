import hashlib
import random
import struct
from typing import Any, List, Optional, Sequence

import bitcoin.base58
from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.hazmat.primitives.asymmetric.utils import (
    Prehashed,
    decode_dss_signature,
    encode_dss_signature,
)
from eth_hash.auto import keccak
from eth_keyfile import extract_key_from_keyfile

from f1r3fly.pb.CasperMessage_pb2 import (
    BlockCommitmentProto,
    BlockMessageProto,
    EvidenceLinkProto,
    JustificationEntryProto,
    JustificationProto,
    MerkleStepProto,
    SlashSystemDeployDataProto,
    StatementProto,
)

VAULTADDR_LENGTH = 40


def blake2b_32(data: bytes = b"") -> hashlib.blake2b:
    return hashlib.blake2b(data, digest_size=32)


# Keys and signatures use secp256k1 through the `cryptography` package
# (OpenSSL), not python-ecdsa, which is open to timing side channels.
_CURVE = ec.SECP256K1()
_ORDER = 0xFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFEBAAEDCE6AF48A03BBFD25E8CD0364141
# Signatures cover a 32-byte blake2b digest. Prehashed uses the algorithm only
# for the digest length, and for the RFC 6979 nonce in deterministic signing.
_ECDSA = ec.ECDSA(Prehashed(hashes.SHA256()))
_ECDSA_DETERMINISTIC = ec.ECDSA(Prehashed(hashes.SHA256()), deterministic_signing=True)


class BadSignatureError(ValueError):
    """A signature does not verify against the public key and the data."""


def _canonize(signature: bytes) -> bytes:
    """Return the DER signature with low S (s <= n/2), the form the node signs."""
    r, s = decode_dss_signature(signature)
    if s > _ORDER // 2:
        s = _ORDER - s
    return encode_dss_signature(r, s)


def gen_deploys_hash_from_block(block: BlockMessageProto) -> bytes:
    hash_obj = b"".join([deploy.SerializeToString() for deploy in block.body.deploys])
    return blake2b_32(hash_obj).digest()


# Block hash: the node's Merkle scheme v4, ported from f1r3node-rust
# casper/src/rust/util/proto_util.rs (protobuf/SOURCE names the commit).
#
#   block_hash = Blake2b256(TOP || leaf(HEADER, header_preimage) || deploys_root)
#
# deploys_root is a Merkle root over user-deploy leaves then system-deploy
# leaves, in body order. header_preimage carries the header, the body's state
# fields, the sorted bonds / rejected-deploy / applied-from-scope roots, the
# justifications root (over the justifications in block order, which signing
# sorts by validator, with their count), the statements root, the finalized
# floor and the block's metadata, each variable-length field prefixed with its
# u32 little-endian length. A block the v6 executor built (protocol 7) also
# carries a v6 body, which the preimage includes after the body's extra bytes;
# a block without one hashes without it. Changing any constant below changes
# every block hash.

BLOCK_HASH_SCHEME_VERSION = 0x04

_INTERIOR_DOMAIN = 0x01
_TOP_DOMAIN = 0x02
_LEAF_PROCESSED_DEPLOY = 0x10
_LEAF_PROCESSED_SYSTEM_DEPLOY = 0x11
_LEAF_HEADER = 0x12
_LEAF_REJECTED_DEPLOY = 0x13
_LEAF_APPLIED_FROM_SCOPE_SIG = 0x14
_LEAF_BOND = 0x15
_LEAF_JUSTIFICATION = 0x16
_LEAF_STATEMENT = 0x17
_LEAF_JUSTIFICATION_COUNT = 0x18
_LEAF_STATEMENT_KINDS = 0x19
# Not a leaf domain: it marks the v6 body inside the header preimage, so it may
# equal a leaf byte.
_V6_BODY_MARKER = 0x16

_EMPTY_ROOT = bytes(32)


def _hash_leaf(domain: int, data: bytes) -> bytes:
    return blake2b_32(bytes([domain]) + data).digest()


def _merkle_parents(level: Sequence[bytes]) -> List[bytes]:
    """One level up a Merkle tree; an odd tail is promoted unhashed."""
    parents = [
        blake2b_32(bytes([_INTERIOR_DOMAIN]) + level[i] + level[i + 1]).digest()
        for i in range(0, len(level) - 1, 2)
    ]
    if len(level) % 2:
        parents.append(level[-1])
    return parents


def _merkle_root(leaves: Sequence[bytes]) -> bytes:
    """Bottom-up binary Merkle root; an odd tail is promoted unhashed."""
    if not leaves:
        return _EMPTY_ROOT
    level = list(leaves)
    while len(level) > 1:
        level = _merkle_parents(level)
    return level[0]


def _merkle_path(leaves: Sequence[bytes], index: int) -> List[MerkleStepProto]:
    """The inclusion path of the leaf at ``index``, leaf level first. A level
    where the leaf is a promoted odd tail adds no step.

    Mirrors ``build_proof`` in the node's ``crypto/src/rust/hash/merkle.rs``.
    """
    if not 0 <= index < len(leaves):
        raise IndexError(f"leaf {index} of a tree of {len(leaves)} leaves")
    path = []
    level = list(leaves)
    while len(level) > 1:
        sibling = index + 1 if index % 2 == 0 else index - 1
        if sibling < len(level):
            path.append(MerkleStepProto(sibling=level[sibling], siblingIsRight=index % 2 == 0))
        level = _merkle_parents(level)
        index //= 2
    return path


def _justification_leaf(justification: JustificationProto) -> bytes:
    validator = justification.validator
    return _hash_leaf(
        _LEAF_JUSTIFICATION,
        struct.pack("<I", len(validator)) + validator + justification.latestBlockHash,
    )


def _justifications_root_of(count: int, tree: bytes) -> bytes:
    return _hash_leaf(_LEAF_JUSTIFICATION_COUNT, struct.pack("<I", count) + tree)


# Statement kinds in the node's kind order (``StatementKind::ALL``), and those
# slash evidence reads, which an evidence link carries whole.
_STATEMENT_KINDS = ("committeeHandoff", "recoveryCommitment", "recovery", "vote")
_EVIDENCE_KINDS = frozenset(("recoveryCommitment", "recovery"))


def _kind_root(statements: Sequence[StatementProto], kind: str) -> bytes:
    """Merkle root over the statements of ``kind``, in body order."""
    return _merkle_root(
        [
            _hash_leaf(_LEAF_STATEMENT, statement.SerializeToString())
            for statement in statements
            if statement.WhichOneof("statement") == kind
        ]
    )


def _statements_root(statements: Sequence[StatementProto]) -> bytes:
    """The root over each statement kind's root, in kind order."""
    return _hash_leaf(
        _LEAF_STATEMENT_KINDS,
        b"".join(_kind_root(statements, kind) for kind in _STATEMENT_KINDS),
    )


def evidence_link(block: BlockMessageProto) -> Optional[EvidenceLinkProto]:
    """The proof, from ``block``'s justifications and body, of the previous
    block its sender names and of the statements slash evidence reads, with
    the root of each other kind; ``None`` for a block that does not name its
    sender.

    Mirrors ``evidence_link`` in the node's ``proto_util.rs``.
    """
    justifications = list(block.justifications)
    index = next(
        (i for i, j in enumerate(justifications) if j.validator == block.sender),
        None,
    )
    if index is None:
        return None
    leaves = [_justification_leaf(justification) for justification in justifications]
    return EvidenceLinkProto(
        justificationCount=len(justifications),
        justificationsTree=_merkle_root(leaves),
        previous=JustificationEntryProto(
            justification=justifications[index],
            index=index,
            path=_merkle_path(leaves, index),
        ),
        statements=[
            statement
            for statement in block.body.statements
            if statement.WhichOneof("statement") in _EVIDENCE_KINDS
        ],
        withheldRoots=[
            _kind_root(block.body.statements, kind)
            for kind in _STATEMENT_KINDS
            if kind not in _EVIDENCE_KINDS
        ],
    )


def equivocation_slash(
    a: BlockMessageProto, b: BlockMessageProto, issuer_public_key: bytes
) -> SlashSystemDeployDataProto:
    """A slash whose evidence is ``a`` and ``b``: their commitments ordered by
    the hash each commits to, each with its link. Raises ``ValueError`` when a
    block does not name its sender, since its link cannot be shown.

    Mirrors ``equivocation_evidence`` in the node's ``proto_util.rs``.
    """
    first, second = sorted((a, b), key=gen_block_hash_from_block)
    first_link, second_link = evidence_link(first), evidence_link(second)
    if first_link is None or second_link is None:
        raise ValueError("a block of the evidence does not name its sender")
    return SlashSystemDeployDataProto(
        issuerPublicKey=issuer_public_key,
        first=block_commitment(first),
        second=block_commitment(second),
        firstLink=first_link,
        secondLink=second_link,
    )


def _deploys_root(block: BlockMessageProto) -> bytes:
    leaves = [
        _hash_leaf(_LEAF_PROCESSED_DEPLOY, deploy.SerializeToString())
        for deploy in block.body.deploys
    ] + [
        _hash_leaf(_LEAF_PROCESSED_SYSTEM_DEPLOY, deploy.SerializeToString())
        for deploy in block.body.systemDeploys
    ]
    return _merkle_root(leaves)


def block_commitment(block: BlockMessageProto) -> BlockCommitmentProto:
    """Everything the block's hash commits to, plus its signature.

    Mirrors ``block_commitment`` in the node's ``proto_util.rs``: the deploys
    are reduced to their Merkle root, so the commitment is enough to recompute
    the block hash and verify the signature without the block body.
    """
    body = block.body
    state = body.state
    commitment = BlockCommitmentProto(
        preStateHash=state.preStateHash,
        postStateHash=state.postStateHash,
        bondsRoot=_merkle_root(
            [
                _hash_leaf(_LEAF_BOND, bond.SerializeToString())
                for bond in sorted(state.bonds, key=lambda bond: bond.validator)
            ]
        ),
        justificationsRoot=_justifications_root_of(
            len(block.justifications),
            _merkle_root([_justification_leaf(j) for j in block.justifications]),
        ),
        blockNumber=state.blockNumber,
        rejectedRoot=_merkle_root(
            [
                _hash_leaf(_LEAF_REJECTED_DEPLOY, rejected.SerializeToString())
                for rejected in sorted(body.rejectedDeploys, key=lambda rejected: rejected.sig)
            ]
        ),
        appliedFromScopeRoot=_merkle_root(
            [_hash_leaf(_LEAF_APPLIED_FROM_SCOPE_SIG, sig) for sig in sorted(body.appliedFromScope)]
        ),
        statementsRoot=_statements_root(body.statements),
        mergeBase=body.mergeBase,
        bodyExtraBytes=body.extraBytes,
        sender=block.sender,
        sigAlgorithm=block.sigAlgorithm,
        seqNum=block.seqNum,
        shardId=block.shardId,
        extraBytes=block.extraBytes,
        deploysRoot=_deploys_root(block),
        sig=block.sig,
    )
    commitment.header.CopyFrom(block.header)
    if state.HasField("floor"):
        commitment.floor.CopyFrom(state.floor)
    if body.HasField("v6"):
        commitment.v6.CopyFrom(body.v6)
    return commitment


def _field(data: bytes) -> bytes:
    return struct.pack("<I", len(data)) + data


def _root(name: str, data: bytes) -> bytes:
    if len(data) != 32:
        raise ValueError(f"{name} is {len(data)} bytes, not 32")
    return data


def _v6_body(commitment: BlockCommitmentProto) -> bytes:
    if not commitment.HasField("v6"):
        return b""
    v6 = commitment.v6.SerializeToString()
    return bytes([_V6_BODY_MARKER]) + struct.pack("<Q", len(v6)) + v6


def _floor(commitment: BlockCommitmentProto) -> bytes:
    if not commitment.HasField("floor"):
        return b"\x00"
    floor = commitment.floor
    return b"".join(
        [
            b"\x01",
            _field(floor.floorHash),
            struct.pack("<q", floor.floorNumber),
            _field(floor.frontierHash),
            struct.pack("<q", floor.frontierNumber),
        ]
    )


def _header_preimage(commitment: BlockCommitmentProto) -> bytes:
    return b"".join(
        [
            bytes([BLOCK_HASH_SCHEME_VERSION]),
            _field(commitment.header.SerializeToString()),
            _field(commitment.preStateHash),
            _field(commitment.postStateHash),
            _root("bondsRoot", commitment.bondsRoot),
            _root("justificationsRoot", commitment.justificationsRoot),
            struct.pack("<q", commitment.blockNumber),
            _root("rejectedRoot", commitment.rejectedRoot),
            _root("appliedFromScopeRoot", commitment.appliedFromScopeRoot),
            _root("statementsRoot", commitment.statementsRoot),
            _floor(commitment),
            _field(commitment.mergeBase),
            _field(commitment.bodyExtraBytes),
            _v6_body(commitment),
            _field(commitment.sender),
            _field(commitment.sigAlgorithm.encode()),
            struct.pack("<i", commitment.seqNum),
            _field(commitment.shardId.encode()),
            _field(commitment.extraBytes),
        ]
    )


def commitment_hash(commitment: BlockCommitmentProto) -> bytes:
    """The block hash a commitment commits to (the node's Merkle scheme v4)."""
    header_leaf = _hash_leaf(_LEAF_HEADER, _header_preimage(commitment))
    deploys_root = _root("deploysRoot", commitment.deploysRoot)
    return blake2b_32(bytes([_TOP_DOMAIN]) + header_leaf + deploys_root).digest()


def gen_block_hash_from_block(block: BlockMessageProto) -> bytes:
    """The block's hash as the node computes it; ignores blockHash and sig."""
    return commitment_hash(block_commitment(block))


def verify_vault_address(vault_address: str) -> bool:
    addr_bytes = bitcoin.base58.decode(vault_address)
    payload = addr_bytes[:-4]
    checksum = addr_bytes[-4:]
    checksum_calc = blake2b_32(payload).digest()
    cal = checksum_calc[:4]
    return checksum == cal and len(addr_bytes) == VAULTADDR_LENGTH


def generate_vault_addr_from_eth(eth_address: str) -> str:
    prefix = b"\0\0\0\0"
    pub_key_hash = keccak(bytes.fromhex(eth_address))
    payload = prefix + pub_key_hash
    payload_chksum = blake2b_32(payload).digest()[:4]
    addr_bytes = payload + payload_chksum
    return bitcoin.base58.encode(addr_bytes)


class PublicKey:
    @classmethod
    def from_bytes(cls, b: bytes) -> "PublicKey":
        """Read a 65-byte (0x04 prefix), 64-byte raw or 33-byte compressed point."""
        if len(b) == 64:
            b = b"\x04" + b
        return cls(ec.EllipticCurvePublicKey.from_encoded_point(_CURVE, b))

    @classmethod
    def from_hex(cls, s: str) -> "PublicKey":
        return cls.from_bytes(bytes.fromhex(s))

    def __init__(self, _pub_key: ec.EllipticCurvePublicKey):
        self._pub_key = _pub_key

    def verify(self, signature: bytes, data: bytes) -> bool:
        """Return True, or raise BadSignatureError."""
        return self.verify_block_hash(signature, blake2b_32(data).digest())

    def verify_block_hash(self, signature: bytes, block_hash: bytes) -> bool:
        """Return True, or raise BadSignatureError."""
        try:
            self._pub_key.verify(signature, block_hash, _ECDSA)
        except InvalidSignature as e:
            raise BadSignatureError("Signature verification failed") from e
        return True

    def to_hex(self, lower: bool = True) -> str:
        return self.to_bytes().hex().lower() if lower else self.to_bytes().hex()

    def to_bytes(self) -> bytes:
        return self._pub_key.public_bytes(
            serialization.Encoding.X962, serialization.PublicFormat.UncompressedPoint
        )

    def get_vault_address(self) -> str:
        eth_address = self.get_eth_address()
        return generate_vault_addr_from_eth(eth_address)

    def get_eth_address(self) -> str:
        return keccak(self.to_bytes()[1:]).hex()[-40:]

    def __hash__(self) -> int:
        return hash(self.to_bytes())

    def __eq__(self, other: Any) -> bool:
        return isinstance(other, self.__class__) and self.to_bytes() == other.to_bytes()


class PrivateKey:
    @classmethod
    def from_eth_keyfile(cls, path: str, password: Optional[str] = None) -> "PrivateKey":
        # eth-keyfile expects password as bytes
        password_bytes = password.encode("utf-8") if password else b""
        key_bytes = extract_key_from_keyfile(path, password_bytes)
        return cls.from_bytes(key_bytes)

    @classmethod
    def generate(cls) -> "PrivateKey":
        return cls(ec.generate_private_key(_CURVE))

    @classmethod
    def from_bytes(cls, b: bytes) -> "PrivateKey":
        if len(b) != 32:
            raise ValueError(f"A private key is 32 bytes, not {len(b)}")
        return cls(ec.derive_private_key(int.from_bytes(b, "big"), _CURVE))

    @classmethod
    def from_hex(cls, s: str) -> "PrivateKey":
        return cls.from_bytes(bytes.fromhex(s))

    @classmethod
    def from_seed(cls, seed: int) -> "PrivateKey":
        rand = random.Random(seed)
        key_bytes = rand.getrandbits(32 * 8).to_bytes(32, "big")
        return cls.from_bytes(key_bytes)

    def __init__(self, _key: ec.EllipticCurvePrivateKey):
        self._key = _key

    def sign(self, data: bytes) -> bytes:
        """Sign the blake2b-256 digest of data. Returns a low-S DER signature."""
        return self.sign_block_hash(blake2b_32(data).digest())

    def sign_deterministic(self, data: bytes, extra_entropy: bytes = b"") -> bytes:
        """Sign like sign(), with an RFC 6979 nonce: the same key and data give
        the same signature. The bytes differ from those of pyf1r3fly versions
        that used python-ecdsa. Extra entropy is not supported."""
        if extra_entropy:
            raise ValueError("extra_entropy is not supported")
        return _canonize(self._key.sign(blake2b_32(data).digest(), _ECDSA_DETERMINISTIC))

    def sign_block_hash(self, block_hash: bytes) -> bytes:
        """Sign a 32-byte digest. Returns a low-S DER signature."""
        return _canonize(self._key.sign(block_hash, _ECDSA))

    def to_bytes(self) -> bytes:
        return self._key.private_numbers().private_value.to_bytes(32, "big")

    def to_hex(self, lower: bool = True) -> str:
        return self.to_bytes().hex().lower() if lower else self.to_bytes().hex()

    def get_public_key(self) -> PublicKey:
        return PublicKey(self._key.public_key())

    def __hash__(self) -> int:
        return hash(self.to_bytes())

    def __eq__(self, other: Any) -> bool:
        return isinstance(other, self.__class__) and self.to_bytes() == other.to_bytes()
