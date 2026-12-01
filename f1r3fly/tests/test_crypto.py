import os

import pytest

from f1r3fly.crypto import (
    BadSignatureError,
    PrivateKey,
    PublicKey,
    blake2b_32,
    verify_vault_address,
)


@pytest.mark.parametrize(
    "input_str,expected_output",
    [
        ("", "0e5751c026e543b2e8ab2eb06099daa1d1e5df47778f7787faab45cdf12fe3a8"),
        ("foo", "b8fe9f7f6255a6fa08f668ab632a8d081ad87983c77cd274e48ce450f0b349fd"),
        (
            "sRHyrQZuEdI5WyvJD1YwCVaUpFEHCCZXF7HIIPMUIABwwr6EWNPRB1s3XkYzobM8TxHA2NHpxjzUzIxk",
            "cb44058e45aeca88339b16c53d3e2544246bc9a6aa4f831cf2099d70037aba61",
        ),
    ],
)
def test_blake2b_32(input_str: str, expected_output: str) -> None:
    actual_output = blake2b_32(input_str.encode()).digest().hex()
    assert expected_output == actual_output


keys_identities = [
    (
        "1000000000000000000000000000000000000000000000000000000000000000",
        "0408ea9666139527a8c1dd94ce4f071fd23c8b350c5a4bb33748c4ba111faccae0620efabbc8ee2782e24e7c0cfb95c5d735b783be9cf0f8e955af34a30e62b945",
        "1111cnoFDAa7GubxBMHpPLbbediPegnjSdZwNjxg9oqYvSvSmfqQL",
    ),
    (
        "1111111111111111111111111111111111111111111111111111111111111111",
        "044f355bdcb7cc0af728ef3cceb9615d90684bb5b2ca5f859ab0f0b704075871aa385b6b1b8ead809ca67454d9683fcf2ba03456d6fe2c4abe2b07f0fbdbb2f1c1",
        "111125UED2qbF3aman9PYvfeTk81TuP4fVL5nYsEXtFyTtaLPcHW61",
    ),
    (
        "2222222222222222222222222222222222222222222222222222222222222222",
        "04466d7fcae563e5cb09a0d1870bb580344804617879a14949cf22285f1bae3f276728176c3c6431f8eeda4538dc37c865e2784f3a9e77d044f33e407797e1278a",
        "1111yoPaoSxvmNRGDpP9GUGToHaCdUFEu3KdbNgTuyydUgg6cty7g",
    ),
]


@pytest.mark.parametrize("key_hex,pub_key_hex,vault_address", keys_identities)
def test_privatekey_function(key_hex: str, pub_key_hex: str, vault_address: str) -> None:
    key = PrivateKey.from_hex(key_hex)
    pub_key = key.get_public_key()
    actual_pub_key_hex = pub_key.to_bytes().hex()
    assert pub_key_hex == actual_pub_key_hex


@pytest.mark.parametrize("key_hex,pub_key_hex,vault_address", keys_identities)
def test_publickey_from_hex(key_hex: str, pub_key_hex: str, vault_address: str) -> None:
    key = PrivateKey.from_hex(key_hex)
    pub_key = PublicKey.from_hex(pub_key_hex)
    expected_pub_key_bytes = key.get_public_key().to_bytes()
    actual_pub_key_bytes = pub_key.to_bytes()
    assert expected_pub_key_bytes == actual_pub_key_bytes


@pytest.mark.parametrize("key_hex,pub_key_hex,vault_address", keys_identities)
def test_key_to_hex(key_hex: str, pub_key_hex: str, vault_address: str) -> None:
    private_key = PrivateKey.from_hex(key_hex)
    assert private_key.to_hex() == key_hex
    public_key = PublicKey.from_hex(pub_key_hex)
    assert public_key.to_hex() == pub_key_hex


@pytest.mark.parametrize("key_hex,pub_key_hex,vault_address", keys_identities)
def test_sign_verify_good(key_hex: str, pub_key_hex: str, vault_address: str) -> None:
    key = PrivateKey.from_hex(key_hex)
    pub_key = PublicKey.from_hex(pub_key_hex)
    message = "hello f1r3fly".encode()
    signature = key.sign(message)
    pub_key.verify(signature, message)


@pytest.mark.parametrize("key_hex,pub_key_hex,vault_address", keys_identities)
def test_sign_verify_bad(key_hex: str, pub_key_hex: str, vault_address: str) -> None:
    key = PrivateKey.from_hex(key_hex)
    pub_key = PublicKey.from_hex(pub_key_hex)
    sign_message = "hello f1r3fly".encode()
    verify_message = "hello world".encode()
    signature = key.sign(sign_message)
    with pytest.raises(BadSignatureError):
        pub_key.verify(signature, verify_message)


@pytest.mark.parametrize("key_hex,pub_key_hex,vault_address", keys_identities)
def test_sign_block_hash_verify_good(key_hex: str, pub_key_hex: str, vault_address: str) -> None:
    key = PrivateKey.from_hex(key_hex)
    pub_key = PublicKey.from_hex(pub_key_hex)
    message = "hello f1r3fly".encode()
    digest = blake2b_32(message).digest()
    signature = key.sign_block_hash(digest)
    pub_key.verify_block_hash(signature, digest)


@pytest.mark.parametrize("key_hex,pub_key_hex,vault_address", keys_identities)
def test_sign_block_hash_verify_bad(key_hex: str, pub_key_hex: str, vault_address: str) -> None:
    key = PrivateKey.from_hex(key_hex)
    pub_key = PublicKey.from_hex(pub_key_hex)
    sign_message = "hello f1r3fly".encode()
    verify_message = "hello world".encode()
    block_hash = blake2b_32(sign_message).digest()
    signature = key.sign_block_hash(block_hash)
    verify_digest = blake2b_32(verify_message).digest()
    with pytest.raises(BadSignatureError):
        pub_key.verify_block_hash(signature, verify_digest)


@pytest.mark.parametrize("key_hex,pub_key_hex,vault_address", keys_identities)
def test_address(key_hex: str, pub_key_hex: str, vault_address: str) -> None:
    pub_key = PublicKey.from_hex(pub_key_hex)
    actual_address = pub_key.get_vault_address()
    assert vault_address == actual_address


def test_private_key_from_eth_path():
    key_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "resources/key.json")
    PrivateKey.from_eth_keyfile(key_path, "testpassword")


def test_vault_address_validation():
    for i in range(20):
        key = PrivateKey.generate()
        assert verify_vault_address(key.get_public_key().get_vault_address()) is True


# Signatures that pyf1r3fly made with python-ecdsa before it moved to the
# `cryptography` package: (key, kind, DER signature over 'hello f1r3fly').
# 'data' is sign_deterministic(); 'block_hash' is sign_block_hash() of its
# blake2b-256 digest; 'high_s' is the 'data' signature with s replaced by n - s.
LEGACY_SIGNATURES = [
    (
        "1000000000000000000000000000000000000000000000000000000000000000",
        "data",
        "3045022100abbcf1353bce204a6d2f99bb41a55346f1a2f9d895714a4193c1ac8ec1af8a92"
        "02200824e174b738bcde71e1c9d432c0c094c5cceea2f634b37ebcf3ea3e1bdd38bd",
    ),
    (
        "1000000000000000000000000000000000000000000000000000000000000000",
        "block_hash",
        "3045022100ebc51b0246f56a0444df19036b7e0438d797f2ab40904fc0aeebf95b568bb0e3"
        "022005fd665dcb591b42d18ccbaf8d0bf52f8dc50eec76c470ad0057cdb8db22011d",
    ),
    (
        "1000000000000000000000000000000000000000000000000000000000000000",
        "high_s",
        "3046022100abbcf1353bce204a6d2f99bb41a55346f1a2f9d895714a4193c1ac8ec1af8a92"
        "022100f7db1e8b48c743218e1e362bcd3f3f69f4e1ee43b913ecbd02de744eb4590884",
    ),
    (
        "1111111111111111111111111111111111111111111111111111111111111111",
        "data",
        "30440220207bfc78564702c5ce78b7ac033221a674a485b51c29b71e6f8623f2ea3ac765"
        "022061b65a82b863f6e47a56df80ffc8cbdc93c6cf3175d3ed256faad52d8927ef43",
    ),
    (
        "1111111111111111111111111111111111111111111111111111111111111111",
        "block_hash",
        "30440220038d91361e4ebe75f9db913d0982f0fd0d466acba803aee600c7cd1b7f41d7e7"
        "0220268c838be885c63fe83418050196dc09250ecd637321c784b700fc607a5f04ce",
    ),
    (
        "1111111111111111111111111111111111111111111111111111111111111111",
        "high_s",
        "30450220207bfc78564702c5ce78b7ac033221a674a485b51c29b71e6f8623f2ea3ac765"
        "0221009e49a57d479c091b85a9207f0037342226e80db53974b3165027895f470e51fe",
    ),
]

SECP256K1_ORDER = 0xFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFEBAAEDCE6AF48A03BBFD25E8CD0364141


def _der_s(signature: bytes) -> int:
    from cryptography.hazmat.primitives.asymmetric.utils import (
        decode_dss_signature,
    )

    return decode_dss_signature(signature)[1]


@pytest.mark.parametrize("key_hex,kind,signature_hex", LEGACY_SIGNATURES)
def test_legacy_signatures_verify(key_hex: str, kind: str, signature_hex: str) -> None:
    pub_key = PrivateKey.from_hex(key_hex).get_public_key()
    message = "hello f1r3fly".encode()
    signature = bytes.fromhex(signature_hex)
    if kind == "block_hash":
        assert pub_key.verify_block_hash(signature, blake2b_32(message).digest())
    else:
        assert pub_key.verify(signature, message)
    with pytest.raises(BadSignatureError):
        pub_key.verify(signature, "hello world".encode())


@pytest.mark.parametrize("key_hex,pub_key_hex,vault_address", keys_identities)
def test_signatures_are_low_s(key_hex: str, pub_key_hex: str, vault_address: str) -> None:
    key = PrivateKey.from_hex(key_hex)
    digest = blake2b_32(b"hello f1r3fly").digest()
    for _ in range(16):
        for signature in (key.sign(b"hello f1r3fly"), key.sign_block_hash(digest)):
            assert _der_s(signature) <= SECP256K1_ORDER // 2
    assert _der_s(key.sign_deterministic(b"hello f1r3fly")) <= SECP256K1_ORDER // 2


@pytest.mark.parametrize("key_hex,pub_key_hex,vault_address", keys_identities)
def test_sign_deterministic(key_hex: str, pub_key_hex: str, vault_address: str) -> None:
    key = PrivateKey.from_hex(key_hex)
    signature = key.sign_deterministic(b"hello f1r3fly")
    assert signature == key.sign_deterministic(b"hello f1r3fly")
    assert signature != key.sign_deterministic(b"hello world")
    assert PublicKey.from_hex(pub_key_hex).verify(signature, b"hello f1r3fly")
    with pytest.raises(ValueError):
        key.sign_deterministic(b"hello f1r3fly", extra_entropy=b"\x01")


@pytest.mark.parametrize("key_hex,pub_key_hex,vault_address", keys_identities)
def test_public_key_encodings(key_hex: str, pub_key_hex: str, vault_address: str) -> None:
    pub_key = PublicKey.from_hex(pub_key_hex)
    raw = bytes.fromhex(pub_key_hex)
    assert PublicKey.from_bytes(raw[1:]) == pub_key
    y_odd = raw[-1] & 1
    compressed = bytes([2 + y_odd]) + raw[1:33]
    assert PublicKey.from_bytes(compressed) == pub_key


@pytest.mark.parametrize("length", [0, 31, 33])
def test_private_key_must_be_32_bytes(length: int) -> None:
    with pytest.raises(ValueError):
        PrivateKey.from_bytes(bytes([1]) * length)


def test_generated_key_round_trips() -> None:
    key = PrivateKey.generate()
    assert PrivateKey.from_bytes(key.to_bytes()) == key
    assert len(key.to_bytes()) == 32
