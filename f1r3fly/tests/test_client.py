import logging
from concurrent import futures
from contextlib import contextmanager
from types import SimpleNamespace
from typing import Generator, List, Optional, Tuple, Union

import grpc
import pytest

from f1r3fly import token_amount, util
from f1r3fly.client import F1r3flyClient, casper_protocol_version
from f1r3fly.crypto import PrivateKey
from f1r3fly.pb.CasperMessage_pb2 import DeployDataProto
from f1r3fly.pb.DeployServiceCommon_pb2 import (
    BlockInfo,
    BlockQuery,
    BlocksQuery,
    BondInfo,
    DeployInfo,
    FindDeployQuery,
    IsFinalizedQuery,
    LastFinalizedBlockQuery,
    LightBlockInfo,
    Status,
)
from f1r3fly.pb.DeployServiceV1_pb2 import (
    BlockInfoResponse,
    BlockResponse,
    DeployResponse,
    FindDeployResponse,
    IsFinalizedResponse,
    LastFinalizedBlockResponse,
    StatusResponse,
)
from f1r3fly.pb.DeployServiceV1_pb2_grpc import (
    DeployServiceServicer,
    add_DeployServiceServicer_to_server,
)
from f1r3fly.pb.ProposeServiceCommon_pb2 import ProposeQuery
from f1r3fly.pb.ProposeServiceV1_pb2 import ProposeResponse
from f1r3fly.pb.ProposeServiceV1_pb2_grpc import (
    ProposeServiceServicer,
    add_ProposeServiceServicer_to_server,
)
from f1r3fly.util import create_deploy_data, verify_deploy_data

key = PrivateKey.generate()


@contextmanager
def deploy_service(
    deploy_service: Union[DeployServiceServicer, ProposeServiceServicer],
) -> Generator[Tuple[grpc.Server, int], None, None]:
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=2))
    if isinstance(deploy_service, DeployServiceServicer):
        add_DeployServiceServicer_to_server(deploy_service, server)
    if isinstance(deploy_service, ProposeServiceServicer):
        add_ProposeServiceServicer_to_server(deploy_service, server)
    port = server.add_insecure_port("0.0.0.0:0")
    assert port != 0
    server.start()
    try:
        yield server, port
    finally:
        server.stop(0)


TEST_HOST = "127.0.0.1"


@pytest.mark.parametrize(
    "key,terms,phlo_price,phlo_limit,valid_after_block_no,timestamp_millis",
    [
        (key, "@0!(2)", 1, 10000, 1, 1000),
        (key, "@0!(2) | @1!(1)", 1, 10000, 10, 1000),
        (key, "@0!(2)", 10, 200000, 10, 3000),
    ],
)
def test_client_deploy(
    key: PrivateKey,
    terms: str,
    phlo_price: int,
    phlo_limit: int,
    valid_after_block_no: int,
    timestamp_millis: int,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    received: List[DeployDataProto] = []

    class DummyDeploySerivce(DeployServiceServicer):
        def doDeploy(
            self, request: DeployDataProto, context: grpc.ServicerContext
        ) -> DeployResponse:
            received.append(request)
            return DeployResponse(result=request.sig.hex())

        def status(self, request: object, context: grpc.ServicerContext) -> StatusResponse:
            return StatusResponse(status=Status(minPhloPrice="1", shardId="blue"))

    with (
        deploy_service(DummyDeploySerivce()) as (server, port),
        F1r3flyClient(TEST_HOST, port) as client,
    ):
        ret = client.deploy(
            key, terms, phlo_price, phlo_limit, valid_after_block_no, timestamp_millis
        )
        assert verify_deploy_data(
            key.get_public_key(),
            bytes.fromhex(ret),
            create_deploy_data(
                key, terms, phlo_price, phlo_limit, valid_after_block_no, timestamp_millis, "blue"
            ),
        )
        assert received[0].timestamp == timestamp_millis

        # Deploys from one key that leave the timestamp to the client share
        # their valid-after block here, so they must not share a timestamp,
        # even within one millisecond.
        monkeypatch.setattr(
            util, "time", SimpleNamespace(time=lambda: 5.0, time_ns=lambda: 5_000_000_000)
        )
        with futures.ThreadPoolExecutor(max_workers=8) as executor:
            list(
                executor.map(
                    lambda _: client.deploy(
                        key, terms, phlo_price, phlo_limit, valid_after_block_no
                    ),
                    range(8),
                )
            )
        assert len({deploy.timestamp for deploy in received[1:]}) == 8


class StubDeployService(DeployServiceServicer):
    """Records deploys and reports a configurable node status."""

    def __init__(
        self,
        min_phlo_price: str = "1",
        max_phlo_limit: Optional[int] = None,
        block_number: int = 1,
    ) -> None:
        self.status_calls = 0
        self.shard = "blue"
        self.min_phlo_price = min_phlo_price
        self.max_phlo_limit = max_phlo_limit
        self.block_number = block_number
        self.deploys: List[DeployDataProto] = []

    def doDeploy(self, request: DeployDataProto, context: grpc.ServicerContext) -> DeployResponse:
        self.deploys.append(request)
        return DeployResponse(result=request.sig.hex())

    def status(self, request: object, context: grpc.ServicerContext) -> StatusResponse:
        self.status_calls += 1
        status = Status(minPhloPrice=self.min_phlo_price, shardId=self.shard)
        if self.max_phlo_limit is not None:
            status.maxPhloLimit = self.max_phlo_limit
        return StatusResponse(status=status)

    def getBlocks(
        self, request: BlocksQuery, context: grpc.ServicerContext
    ) -> Generator[BlockInfoResponse, None, None]:
        yield BlockInfoResponse(blockInfo=LightBlockInfo(blockNumber=self.block_number))


def test_signing_shard_is_bound_to_the_client_and_uses_existing_fee_reads() -> None:
    service = StubDeployService()
    with deploy_service(service) as (_, port), F1r3flyClient(TEST_HOST, port) as client:
        for _ in range(2):
            client.deploy(key, "Nil")
        assert [d.shardId for d in service.deploys] == ["blue", "blue"]
        assert service.status_calls == 2
        service.shard = "green"
        with pytest.raises(ValueError, match="'green' differs from this client's shard 'blue'"):
            client.deploy(key, "Nil")
        with F1r3flyClient(TEST_HOST, port) as other:
            other.deploy(key, "Nil")
        assert [d.shardId for d in service.deploys] == ["blue", "blue", "green"]


def test_missing_shard_requires_a_pin_and_mismatches_fail_before_submission() -> None:
    service = StubDeployService()
    service.shard = ""
    with deploy_service(service) as (_, port), F1r3flyClient(TEST_HOST, port) as client:
        with pytest.raises(ValueError, match="did not report a shard"):
            client.deploy(key, "Nil")
        with F1r3flyClient(TEST_HOST, port, shard_id="blue") as pinned:
            pinned.deploy(key, "Nil")
            service.shard = "green"
            with pytest.raises(ValueError, match="'green' differs from this client's shard 'blue'"):
                pinned.deploy(key, "Nil")
        assert [d.shardId for d in service.deploys] == ["blue"]


def test_deploy_defaults_to_validator_minimum_price() -> None:
    service = StubDeployService(min_phlo_price="100000000000")
    with deploy_service(service) as (server, port), F1r3flyClient(TEST_HOST, port) as client:
        client.deploy(key, "@0!(1)", phlo_limit=100_000)

    assert token_amount.decode(service.deploys[0].phloPrice) == 100_000_000_000
    assert service.deploys[0].phloLimit == 100_000


def test_deploy_with_vabn_filled_defaults_to_validator_minimum_price() -> None:
    service = StubDeployService(min_phlo_price="42", block_number=7)
    with deploy_service(service) as (server, port), F1r3flyClient(TEST_HOST, port) as client:
        client.deploy_with_vabn_filled(key, "@0!(1)")

    assert token_amount.decode(service.deploys[0].phloPrice) == 42
    assert service.deploys[0].validAfterBlockNumber == 7


def test_deploy_rejects_price_below_validator_minimum() -> None:
    service = StubDeployService(min_phlo_price="42")
    with deploy_service(service) as (server, port), F1r3flyClient(TEST_HOST, port) as client:
        with pytest.raises(ValueError, match="below the validator minimum of 42"):
            client.deploy(key, "@0!(1)", phlo_price=41)

    assert service.deploys == []


def test_deploy_caps_default_limit_at_validator_maximum() -> None:
    service = StubDeployService(min_phlo_price="1", max_phlo_limit=20_000_000)
    with deploy_service(service) as (server, port), F1r3flyClient(TEST_HOST, port) as client:
        client.deploy(key, "@0!(1)", phlo_price=1, default_phlo_limit=100_000_000)

    assert token_amount.decode(service.deploys[0].phloPrice) == 1
    assert service.deploys[0].phloLimit == 20_000_000


def test_deploy_rejects_explicit_limit_above_validator_maximum() -> None:
    service = StubDeployService(min_phlo_price="1", max_phlo_limit=20_000_000)
    with deploy_service(service) as (server, port), F1r3flyClient(TEST_HOST, port) as client:
        with pytest.raises(ValueError, match="above the validator maximum of 20000000"):
            client.deploy(key, "@0!(1)", phlo_price=1, phlo_limit=20_000_001)

    assert service.deploys == []


def test_deploy_accepts_explicit_limit_at_validator_maximum() -> None:
    service = StubDeployService(min_phlo_price="1", max_phlo_limit=20_000_000)
    with deploy_service(service) as (server, port), F1r3flyClient(TEST_HOST, port) as client:
        client.deploy(key, "@0!(1)", phlo_price=1, phlo_limit=20_000_000)

    assert service.deploys[0].phloLimit == 20_000_000


def test_deploy_uses_a_zero_validator_minimum_exactly() -> None:
    service = StubDeployService(min_phlo_price="0")
    with deploy_service(service) as (server, port), F1r3flyClient(TEST_HOST, port) as client:
        client.deploy(key, "@0!(1)")

    assert token_amount.decode(service.deploys[0].phloPrice) == 0


def test_deploy_keeps_requested_limit_without_validator_cap() -> None:
    service = StubDeployService(min_phlo_price="1")
    with deploy_service(service) as (server, port), F1r3flyClient(TEST_HOST, port) as client:
        client.deploy(key, "@0!(1)", phlo_price=7, phlo_limit=50_000)

    assert token_amount.decode(service.deploys[0].phloPrice) == 7
    assert service.deploys[0].phloLimit == 50_000


@pytest.mark.parametrize("cap", [0, -1])
def test_deploy_rejects_invalid_validator_limit_cap(cap: int) -> None:
    service = StubDeployService(min_phlo_price="1", max_phlo_limit=cap)
    with deploy_service(service) as (server, port), F1r3flyClient(TEST_HOST, port) as client:
        with pytest.raises(ValueError, match="invalid maximum Phlo limit"):
            client.deploy(key, "@0!(1)", phlo_price=1, phlo_limit=50_000)

    assert service.deploys == []


def test_client_show_block() -> None:
    request_block_hash = "asdasdasdasd"
    sender = "a"
    seqNum = 1
    sig = "sig"
    sigAlgorithm = "sigal"
    shardId = "f1r3fly"
    extraBytes = b"extraBytes"
    version = 1
    timestamp = 10000000
    headerExtraBytes = b"headerExtraBytes"
    parentsHashList = ["abc"]
    blockNumber = 1
    preStateHash = "preStateHash"
    postStateHash = "postStateHash"
    bodyExtraBytes = b"bodyExtraBytes"
    bond = BondInfo(validator="a", stake="100")
    blockSize = "100"
    deployCount = 1
    faultTolerance = 0.2
    deploy = DeployInfo(
        deployer="a",
        term="1",
        timestamp=timestamp,
        sig=sig,
        sigAlgorithm=sigAlgorithm,
        phloPrice="1",
        phloLimit=100000,
        validAfterBlockNumber=1,
        cost=100,
        errored=False,
        systemDeployError="none",
    )

    class DummyDeploySerivce(DeployServiceServicer):
        def getBlock(self, request: BlockQuery, context: grpc.ServicerContext) -> BlockResponse:
            return BlockResponse(
                blockInfo=BlockInfo(
                    blockInfo=LightBlockInfo(
                        blockHash=request_block_hash,
                        sender=sender,
                        seqNum=seqNum,
                        sig=sig,
                        sigAlgorithm=sigAlgorithm,
                        shardId=shardId,
                        extraBytes=extraBytes,
                        version=version,
                        timestamp=timestamp,
                        headerExtraBytes=headerExtraBytes,
                        parentsHashList=parentsHashList,
                        blockNumber=blockNumber,
                        preStateHash=preStateHash,
                        postStateHash=postStateHash,
                        bodyExtraBytes=bodyExtraBytes,
                        bonds=[bond],
                        blockSize=blockSize,
                        deployCount=deployCount,
                        faultTolerance=faultTolerance,
                    ),
                    deploys=[deploy],
                )
            )

    with (
        deploy_service(DummyDeploySerivce()) as (server, port),
        F1r3flyClient(TEST_HOST, port) as client,
    ):
        block = client.show_block(request_block_hash)
        block_info = block.blockInfo
        assert block_info.blockHash == request_block_hash
        assert block_info.sender == sender
        assert block_info.seqNum == seqNum
        assert block_info.sig == sig
        assert block_info.sigAlgorithm == sigAlgorithm
        assert block_info.shardId == shardId
        assert block_info.extraBytes == extraBytes
        assert block_info.version == version
        assert block_info.timestamp == timestamp
        assert block_info.headerExtraBytes == headerExtraBytes
        assert block_info.parentsHashList == parentsHashList
        assert block_info.blockNumber == blockNumber
        assert block_info.preStateHash == preStateHash
        assert block_info.postStateHash == postStateHash
        assert block_info.bodyExtraBytes == bodyExtraBytes
        assert block_info.blockSize == blockSize
        assert block_info.deployCount == deployCount
        assert block_info.faultTolerance == pytest.approx(faultTolerance)
        bond_info = block_info.bonds[0]
        assert bond_info.validator == bond.validator
        assert bond_info.stake == bond.stake

        deploy_info = block.deploys[0]
        assert deploy_info.deployer == deploy.deployer
        assert deploy_info.term == deploy.term
        assert deploy_info.timestamp == deploy.timestamp
        assert deploy_info.sig == deploy.sig
        assert deploy_info.sigAlgorithm == deploy.sigAlgorithm
        assert deploy_info.phloPrice == deploy.phloPrice
        assert deploy_info.phloLimit == deploy.phloLimit
        assert deploy_info.validAfterBlockNumber == deploy.validAfterBlockNumber
        assert deploy_info.cost == deploy.cost
        assert deploy_info.errored == deploy.errored
        assert deploy_info.systemDeployError == deploy.systemDeployError


def test_client_show_blocks() -> None:
    request_block_hash = "asdasdasdasd"
    sender = "a"
    seqNum = 1
    sig = "sig"
    sigAlgorithm = "sigal"
    shardId = "f1r3fly"
    extraBytes = b"extraBytes"
    version = 1
    timestamp = 10000000
    headerExtraBytes = b"headerExtraBytes"
    parentsHashList = ["abc"]
    blockNumber = 1
    preStateHash = "preStateHash"
    postStateHash = "postStateHash"
    bodyExtraBytes = b"bodyExtraBytes"
    bond = BondInfo(validator="a", stake="100")
    blockSize = "100"
    deployCount = 1
    faultTolerance = 0.2

    class DummyDeploySerivce(DeployServiceServicer):
        def getBlocks(
            self, request: BlocksQuery, context: grpc.ServicerContext
        ) -> Generator[BlockInfoResponse, None, None]:
            yield BlockInfoResponse(
                blockInfo=LightBlockInfo(
                    blockHash=request_block_hash,
                    sender=sender,
                    seqNum=seqNum,
                    sig=sig,
                    sigAlgorithm=sigAlgorithm,
                    shardId=shardId,
                    extraBytes=extraBytes,
                    version=version,
                    timestamp=timestamp,
                    headerExtraBytes=headerExtraBytes,
                    parentsHashList=parentsHashList,
                    blockNumber=blockNumber,
                    preStateHash=preStateHash,
                    postStateHash=postStateHash,
                    bodyExtraBytes=bodyExtraBytes,
                    bonds=[bond],
                    blockSize=blockSize,
                    deployCount=deployCount,
                    faultTolerance=faultTolerance,
                )
            )

    with (
        deploy_service(DummyDeploySerivce()) as (server, port),
        F1r3flyClient(TEST_HOST, port) as client,
    ):
        blocks = client.show_blocks()
        block_info = blocks[0]
        assert len(blocks) == 1
        assert block_info.blockHash == request_block_hash
        assert block_info.sender == sender
        assert block_info.seqNum == seqNum
        assert block_info.sig == sig
        assert block_info.sigAlgorithm == sigAlgorithm
        assert block_info.shardId == shardId
        assert block_info.extraBytes == extraBytes
        assert block_info.version == version
        assert block_info.timestamp == timestamp
        assert block_info.headerExtraBytes == headerExtraBytes
        assert block_info.parentsHashList == parentsHashList
        assert block_info.blockNumber == blockNumber
        assert block_info.preStateHash == preStateHash
        assert block_info.postStateHash == postStateHash
        assert block_info.bodyExtraBytes == bodyExtraBytes
        assert block_info.blockSize == blockSize
        assert block_info.deployCount == deployCount
        assert block_info.faultTolerance == pytest.approx(faultTolerance)
        bond_info = block_info.bonds[0]
        assert bond_info.validator == bond.validator
        assert bond_info.stake == bond.stake


def test_client_propose() -> None:
    block_hash = "abcabcabc"

    class DummyProposeService(ProposeServiceServicer):
        def propose(self, request: ProposeQuery, context: grpc.ServicerContext) -> ProposeResponse:
            return ProposeResponse(result="Success! Block {} created and added.".format(block_hash))

    with (
        deploy_service(DummyProposeService()) as (server, port),
        F1r3flyClient(TEST_HOST, port) as client,
    ):
        hash = client.propose()
        assert hash == block_hash


def test_client_logs_responses_on_its_own_logger(caplog: pytest.LogCaptureFixture) -> None:
    class DummyProposeService(ProposeServiceServicer):
        def propose(self, request: ProposeQuery, context: grpc.ServicerContext) -> ProposeResponse:
            return ProposeResponse(result="Success! Block abc created and added.")

    with (
        deploy_service(DummyProposeService()) as (server, port),
        F1r3flyClient(TEST_HOST, port) as client,
    ):
        with caplog.at_level(logging.DEBUG, logger="f1r3fly.client"):
            client.propose()
        assert [r.name for r in caplog.records if r.getMessage().startswith("gRPC response")] == [
            "f1r3fly.client"
        ]
        caplog.clear()
        with caplog.at_level(logging.DEBUG), caplog.at_level(logging.INFO, logger="f1r3fly.client"):
            client.propose()
        assert not [r for r in caplog.records if r.getMessage().startswith("gRPC response")]


def test_client_find_deploy() -> None:
    deploy_id = "61e594124ca6af84a5468d98b34a4f3431ef39c54c6cf07fe6fbf8b079ef64f6"

    class DummyDeployService(DeployServiceServicer):
        def findDeploy(
            self, request: FindDeployQuery, context: grpc.ServicerContext
        ) -> FindDeployResponse:
            return FindDeployResponse(blockInfo=LightBlockInfo())

    with (
        deploy_service(DummyDeployService()) as (server, port),
        F1r3flyClient(TEST_HOST, port) as client,
    ):
        assert client.find_deploy(deploy_id)


def test_client_last_finalized_block() -> None:
    class DummyDeployService(DeployServiceServicer):
        def lastFinalizedBlock(
            self, request: LastFinalizedBlockQuery, context: grpc.ServicerContext
        ) -> LastFinalizedBlockResponse:
            return LastFinalizedBlockResponse(blockInfo=BlockInfo())

    with (
        deploy_service(DummyDeployService()) as (server, port),
        F1r3flyClient(TEST_HOST, port) as client,
    ):
        assert client.last_finalized_block()


def test_client_is_finalized_block() -> None:
    class DummyDeployService(DeployServiceServicer):
        def isFinalized(
            self, request: IsFinalizedQuery, context: grpc.ServicerContext
        ) -> IsFinalizedResponse:
            return IsFinalizedResponse(isFinalized=True)

    with (
        deploy_service(DummyDeployService()) as (server, port),
        F1r3flyClient(TEST_HOST, port) as client,
    ):
        assert client.is_finalized("asd")


@pytest.mark.parametrize("reported, expected", [(None, 1), (1, 1), (7, 7)])
def test_casper_protocol_version(reported: Optional[int], expected: int) -> None:
    status = Status()
    if reported is not None:
        status.casperProtocolVersion = reported
    assert casper_protocol_version(status) == expected


def test_client_reads_casper_protocol_version() -> None:
    class Protocol7(StubDeployService):
        def status(self, request: object, context: grpc.ServicerContext) -> StatusResponse:
            return StatusResponse(status=Status(minPhloPrice="1", casperProtocolVersion=7))

    with (
        deploy_service(Protocol7(min_phlo_price="1")) as (server, port),
        F1r3flyClient(TEST_HOST, port) as client,
    ):
        assert client.casper_protocol_version() == 7
    with (
        deploy_service(StubDeployService(min_phlo_price="1")) as (server, port),
        F1r3flyClient(TEST_HOST, port) as client,
    ):
        assert client.casper_protocol_version() == 1


def test_default_deploy_sends_only_fields_a_dev_node_knows() -> None:
    """A node dev build has no cosignatures; a default deploy must not send them."""
    service = StubDeployService(min_phlo_price="1")
    with deploy_service(service) as (server, port), F1r3flyClient(TEST_HOST, port) as client:
        client.deploy(key, "@0!(1)", phlo_limit=100_000)
    sent = {field.name for field, _ in service.deploys[0].ListFields()}
    assert not sent & {"cosignatures", "requiredCosigners"}
