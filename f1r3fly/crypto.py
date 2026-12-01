import hashlib
import random
from typing import Any, Optional

import bitcoin.base58
from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.hazmat.primitives.asymmetric.utils import (
    Prehashed, decode_dss_signature, encode_dss_signature,
)
from eth_hash.auto import keccak
from eth_keyfile import extract_key_from_keyfile
from google.protobuf.wrappers_pb2 import Int32Value, StringValue

from f1r3fly.pb.CasperMessage_pb2 import BlockMessageProto

VAULTADDR_LENGTH = 40


def blake2b_32(data: bytes = b'') -> hashlib.blake2b:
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


def gen_block_hash_from_block(block: BlockMessageProto) -> bytes:
    signed_obj = b''.join([block.header.SerializeToString(),
                           block.body.SerializeToString(),
                           block.sender,
                           StringValue(value=block.sigAlgorithm).SerializeToString(),
                           Int32Value(value=block.seqNum).SerializeToString(),
                           StringValue(value=block.shardId).SerializeToString(),
                           block.extraBytes])
    return blake2b_32(signed_obj).digest()


def verify_vault_address(vault_address: str) -> bool:
    addrBytes = bitcoin.base58.decode(vault_address)
    payload = addrBytes[:-4]
    checksum = addrBytes[-4:]
    checksumCalc = blake2b_32(payload).digest()
    cal = checksumCalc[:4]
    return checksum == cal and len(addrBytes) == VAULTADDR_LENGTH


def generate_vault_addr_from_eth(eth_address: str) -> str:
    prefix = b'\0\0\0\0'
    pub_key_hash = keccak(bytes.fromhex(eth_address))
    payload = prefix + pub_key_hash
    payload_chksum = blake2b_32(payload).digest()[:4]
    addr_bytes = payload + payload_chksum
    return bitcoin.base58.encode(addr_bytes)


class PublicKey:

    @classmethod
    def from_bytes(cls, b: bytes) -> 'PublicKey':
        """Read a 65-byte (0x04 prefix), 64-byte raw or 33-byte compressed point."""
        if len(b) == 64:
            b = b'\x04' + b
        return cls(ec.EllipticCurvePublicKey.from_encoded_point(_CURVE, b))

    @classmethod
    def from_hex(cls, s: str) -> 'PublicKey':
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
            raise BadSignatureError('Signature verification failed') from e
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
    def from_eth_keyfile(cls, path: str, password: Optional[str] = None) -> 'PrivateKey':
        # eth-keyfile expects password as bytes
        password_bytes = password.encode('utf-8') if password else b''
        key_bytes = extract_key_from_keyfile(path, password_bytes)
        return cls.from_bytes(key_bytes)

    @classmethod
    def generate(cls) -> 'PrivateKey':
        return cls(ec.generate_private_key(_CURVE))

    @classmethod
    def from_bytes(cls, b: bytes) -> 'PrivateKey':
        if len(b) != 32:
            raise ValueError(f'A private key is 32 bytes, not {len(b)}')
        return cls(ec.derive_private_key(int.from_bytes(b, 'big'), _CURVE))

    @classmethod
    def from_hex(cls, s: str) -> 'PrivateKey':
        return cls.from_bytes(bytes.fromhex(s))

    @classmethod
    def from_seed(cls, seed: int) -> 'PrivateKey':
        rand = random.Random(seed)
        key_bytes = rand.getrandbits(32 * 8).to_bytes(32, 'big')
        return cls.from_bytes(key_bytes)

    def __init__(self, _key: ec.EllipticCurvePrivateKey):
        self._key = _key

    def sign(self, data: bytes) -> bytes:
        """Sign the blake2b-256 digest of data. Returns a low-S DER signature."""
        return self.sign_block_hash(blake2b_32(data).digest())

    def sign_deterministic(self, data: bytes, extra_entropy: bytes = b'') -> bytes:
        """Sign like sign(), with an RFC 6979 nonce: the same key and data give
        the same signature. The bytes differ from those of pyf1r3fly versions
        that used python-ecdsa. Extra entropy is not supported."""
        if extra_entropy:
            raise ValueError('extra_entropy is not supported')
        return _canonize(
            self._key.sign(blake2b_32(data).digest(), _ECDSA_DETERMINISTIC)
        )

    def sign_block_hash(self, block_hash: bytes) -> bytes:
        """Sign a 32-byte digest. Returns a low-S DER signature."""
        return _canonize(self._key.sign(block_hash, _ECDSA))

    def to_bytes(self) -> bytes:
        return self._key.private_numbers().private_value.to_bytes(32, 'big')

    def to_hex(self, lower: bool = True) -> str:
        return self.to_bytes().hex().lower() if lower else self.to_bytes().hex()

    def get_public_key(self) -> PublicKey:
        return PublicKey(self._key.public_key())

    def __hash__(self) -> int:
        return hash(self.to_bytes())

    def __eq__(self, other: Any) -> bool:
        return isinstance(other, self.__class__) and self.to_bytes() == other.to_bytes()
