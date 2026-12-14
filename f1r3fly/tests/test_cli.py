import json

import grpc
import pytest
from click.testing import CliRunner

from f1r3fly import token_amount
from f1r3fly.__main__ import cli
from f1r3fly.crypto import PrivateKey
from f1r3fly.pb.CasperMessage_pb2 import DeployDataProto
from f1r3fly.pb.DeployServiceV1_pb2 import DeployResponse
from f1r3fly.pb.DeployServiceV1_pb2_grpc import DeployServiceServicer
from f1r3fly.util import verify_deploy_data

from .test_client import deploy_service

key = PrivateKey.generate()


def test_get_vault_addr_from_private():
    runner = CliRunner()
    result = runner.invoke(
        cli,
        [
            "get-vault-addr",
            "--input-type",
            "private",
            "--input",
            "1000000000000000000000000000000000000000000000000000000000000000",
        ],
    )
    assert result.exit_code == 0
    assert (
        result.output
        == "Vault Address is : 1111cnoFDAa7GubxBMHpPLbbediPegnjSdZwNjxg9oqYvSvSmfqQL\n"
    )

    result = runner.invoke(
        cli,
        [
            "--json-output",
            "get-vault-addr",
            "--input-type",
            "private",
            "--input",
            "1000000000000000000000000000000000000000000000000000000000000000",
        ],
    )
    assert result.exit_code == 0
    j = json.loads(result.output)
    assert j["vaultAddress"] == "1111cnoFDAa7GubxBMHpPLbbediPegnjSdZwNjxg9oqYvSvSmfqQL"


def test_get_vault_addr_from_pub():
    runner = CliRunner()
    result = runner.invoke(
        cli,
        [
            "get-vault-addr",
            "--input-type",
            "public",
            "--input",
            "0408ea9666139527a8c1dd94ce4f071fd23c8b350c5a4bb33748c4ba111faccae0620efabbc8ee2782e24e7c0cfb95c5d735b783be9cf0f8e955af34a30e62b945",
        ],
    )
    assert result.exit_code == 0
    assert (
        result.output
        == "Vault Address is : 1111cnoFDAa7GubxBMHpPLbbediPegnjSdZwNjxg9oqYvSvSmfqQL\n"
    )

    result = runner.invoke(
        cli,
        [
            "--json-output",
            "get-vault-addr",
            "--input-type",
            "public",
            "--input",
            "0408ea9666139527a8c1dd94ce4f071fd23c8b350c5a4bb33748c4ba111faccae0620efabbc8ee2782e24e7c0cfb95c5d735b783be9cf0f8e955af34a30e62b945",
        ],
    )
    assert result.exit_code == 0
    j = json.loads(result.output)
    assert j["vaultAddress"] == "1111cnoFDAa7GubxBMHpPLbbediPegnjSdZwNjxg9oqYvSvSmfqQL"


def test_get_vault_addr_from_eth():
    runner = CliRunner()
    result = runner.invoke(
        cli,
        [
            "get-vault-addr",
            "--input-type",
            "eth",
            "--input",
            "7b2419e0ee0bd034f7bf24874c12512acac6e21c",
        ],
    )
    assert result.exit_code == 0
    assert (
        result.output
        == "Vault Address is : 1111cnoFDAa7GubxBMHpPLbbediPegnjSdZwNjxg9oqYvSvSmfqQL\n"
    )

    result = runner.invoke(
        cli,
        [
            "--json-output",
            "get-vault-addr",
            "--input-type",
            "eth",
            "--input",
            "7b2419e0ee0bd034f7bf24874c12512acac6e21c",
        ],
    )
    assert result.exit_code == 0
    j = json.loads(result.output)
    assert j["vaultAddress"] == "1111cnoFDAa7GubxBMHpPLbbediPegnjSdZwNjxg9oqYvSvSmfqQL"


def test_get_vault_addr_from_err():
    runner = CliRunner()
    result = runner.invoke(
        cli,
        [
            "get-vault-addr",
            "--input-type",
            "eth",
            "--input",
            "7b2419e0ee0bd034f7bf24874c12512acac6e1c",
        ],
    )
    assert result.exit_code == 1
    assert result.output == ""


@pytest.mark.parametrize(
    "key,terms,phlo_price,phlo_limit,valid_after_block_no,timestamp_millis",
    [
        (key, "@0!(2)", 1, 10000, 1, 1000),
        (key, "@0!(2) | @1!(1)", 1, 10000, 10, 1000),
        (key, "@0!(2)", 10, 200000, 10, 3000),
    ],
)
def test_sign_deploy(
    key: PrivateKey,
    terms: str,
    phlo_price: int,
    phlo_limit: int,
    valid_after_block_no: int,
    timestamp_millis: int,
):
    runner = CliRunner(env={"FIREFLY_SHARD_ID": "blue"})
    result = runner.invoke(
        cli,
        [
            "--json-output",
            "sign-deploy",
            "--private-key",
            key.to_hex(),
            "--term",
            terms,
            "--phlo-price",
            phlo_price,
            "--phlo-limit",
            phlo_limit,
            "--valid-after-block-number",
            valid_after_block_no,
            "--timestamp",
            timestamp_millis,
            "--sig-algorithm",
            "secp256k1",
        ],
    )
    assert result.exit_code == 0
    sig = json.loads(result.output)

    data = DeployDataProto(
        deployer=key.get_public_key().to_bytes(),
        term=terms,
        phloPrice=token_amount.encode(phlo_price),
        phloLimit=phlo_limit,
        validAfterBlockNumber=valid_after_block_no,
        timestamp=timestamp_millis,
        sigAlgorithm="secp256k1",
        shardId="blue",
    )
    assert verify_deploy_data(key.get_public_key(), bytes.fromhex(sig["signature"]), data)


def test_sign_deploy_requires_a_shard():
    result = CliRunner().invoke(
        cli,
        [
            "sign-deploy",
            "--private-key",
            key.to_hex(),
            "--term",
            "Nil",
            "--phlo-price",
            1,
            "--phlo-limit",
            10000,
            "--valid-after-block-number",
            1,
            "--timestamp",
            1000,
        ],
    )
    assert result.exit_code == 2
    assert "--shard-id" in result.output


@pytest.mark.parametrize(
    "key,terms,phlo_price,phlo_limit,valid_after_block_no,timestamp_millis",
    [
        (key, "@0!(2)", 1, 10000, 1, 1000),
        (key, "@0!(2) | @1!(1)", 1, 10000, 10, 1000),
        (key, "@0!(2)", 10, 200000, 10, 3000),
    ],
)
def test_submit_deploy(
    key: PrivateKey,
    terms: str,
    phlo_price: int,
    phlo_limit: int,
    valid_after_block_no: int,
    timestamp_millis: int,
):
    class DummyDeploySerivce(DeployServiceServicer):
        def doDeploy(
            self, request: DeployDataProto, context: grpc.ServicerContext
        ) -> DeployResponse:
            return DeployResponse(result=request.sig.hex())

    with deploy_service(DummyDeploySerivce()) as (server, port):
        runner = CliRunner()
        result = runner.invoke(
            cli,
            [
                "--json-output",
                "submit-deploy",
                "--deployer",
                key.get_public_key().to_hex(),
                "--term",
                terms,
                "--phlo-price",
                phlo_price,
                "--phlo-limit",
                phlo_limit,
                "--valid-after-block-number",
                valid_after_block_no,
                "--timestamp",
                timestamp_millis,
                "--sig-algorithm",
                "secp256k1",
                "--shard-id",
                "blue",
                "--sig",
                "1111",
                "--host",
                "localhost",
                "--port",
                port,
            ],
        )
        assert result.exit_code == 0
        res = json.loads(result.output)
        assert res["deployID"] == "1111"
