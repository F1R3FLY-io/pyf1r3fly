import logging
import os
import re
from types import TracebackType
from typing import (
    Any,
    Dict,
    Iterable,
    Iterator,
    List,
    Optional,
    Tuple,
    Type,
    TypeVar,
    Union,
)

import grpc

from . import token_amount
from .const import DEFAULT_PHLO_LIMIT
from .crypto import PrivateKey, PublicKey
from .par import par_as_int, par_value
from .param import Params
from .pb.CasperMessage_pb2 import DeployDataProto
from .pb.DeployServiceCommon_pb2 import (
    BlockInfo,
    BlockQuery,
    BlocksQuery,
    BlocksQueryByHeight,
    BondStatusQuery,
    ContinuationAtNameQuery,
    DataAtNameByBlockQuery,
    DeployFinalizationStatusInfo,
    DeployFinalizationStatusQuery,
    ExploratoryDeployQuery,
    FindDeployQuery,
    IsFinalizedQuery,
    LastFinalizedBlockQuery,
    LightBlockInfo,
    PrivateNamePreviewQuery,
    ReportQuery,
    SingleReport,
    Status,
    VisualizeDagQuery,
)
from .pb.DeployServiceV1_pb2 import (
    BlockInfoResponse,
    BlockResponse,
    ContinuationAtNameResponse,
    DeployResponse,
    EventInfoResponse,
    ExploratoryDeployResponse,
    FileDownloadRequest,
    FileUploadChunk,
    FileUploadMetadata,
    FileUploadResult,
    PrivateNamePreviewResponse,
    RhoDataPayload,
    VisualizeBlocksResponse,
)
from .pb.DeployServiceV1_pb2_grpc import DeployServiceStub
from .pb.ProposeServiceCommon_pb2 import ProposeQuery
from .pb.ProposeServiceV1_pb2 import ProposeResponse
from .pb.ProposeServiceV1_pb2_grpc import ProposeServiceStub
from .pb.RhoTypes_pb2 import Expr, GDeployId, GUnforgeable, Par
from .report import DeployWithTransaction, Report, Transaction
from .util import (
    blake2b_256_hex_file,
    create_deploy_data,
    create_file_upload_metadata,
)

GRPC_Response_T = Union[
    ProposeResponse,
    DeployResponse,
    BlockResponse,
    BlockInfoResponse,
    ExploratoryDeployResponse,
    VisualizeBlocksResponse,
]

GRPC_StreamResponse_T = Union[BlockInfoResponse, VisualizeBlocksResponse]
T = TypeVar("T")

logger = logging.getLogger(__name__)

DEFAULT_CHUNK_SIZE = 1024 * 1024  # 1 MB

propose_result_match = re.compile(r"Success! Block (?P<block_hash>[0-9a-f]+) created and added.")


class F1r3flyClientException(Exception):
    def __init__(self, message: str) -> None:
        super().__init__(message)


#: Node service-error codes (node #789) and whether the same signed deploy
#: can be sent again later. ``seed_reuse`` needs a new timestamp and signature;
#: ``validator_not_bonded`` can go to a bonded validator while it is valid.
NODE_REFUSAL_CODES: Dict[str, bool] = {
    "deploy_pool_busy": True,
    "deploy_admission_busy": True,
    "invalid_deploy_window": True,
    "validator_not_bonded": True,
    "deploy_too_large": False,
    "deploy_expired": False,
    "seed_reuse": False,
}

#: A deploy queue's full-queue message prefixes and their legacy congestion
#: causes (node #990). The queue did not hold the deploy.
_QUEUE_FULL_PREFIXES = (
    ("deploy queue is full for this deployer", "deployer_share"),
    ("deploy queue is full: the validator has created no block", "validator_idle"),
    ("deploy queue is full: the validator is taking fewer deploys", "validator"),
    ("deploy queue is full: the shard's finality", "shard"),
    ("deploy queue is full: the signed deploys the queue holds", "storage"),
    ("deploy queue is full:", None),
)

#: A deploy queue's availability refusals (node #990): message prefix and code.
_QUEUE_UNAVAILABLE = (
    ("deploy queue is not connected to its node", "node_unavailable"),
    ("deploy queue is shutting down", "deploy_queue_stopped"),
)

_QUEUE_CONGESTION_CAUSES = frozenset(
    {
        "validator",
        "validator_idle",
        "shard",
        "storage",
        "deployer_share",
    }
)

_QUEUE_FULL_CODE = "deploy_queue_full"

_ALREADY_KNOWN_PREFIX = "Deploy already known: "


class DeployAdmissionRefused(F1r3flyClientException):
    """The node or its deploy queue explicitly did not accept this deploy.

    ``retryable`` says whether the same signed deploy can be sent again,
    after ``retry_after`` seconds when the deploy queue gave a wait.
    ``seed_reuse`` is not retryable: it needs a new timestamp and signature.
    ``validator_not_bonded`` is retryable on a bonded validator while the
    deploy remains valid. A full deploy queue reports ``congestion`` as
    ``validator``, ``validator_idle``, ``shard``, ``storage``,
    ``deployer_share`` or ``None`` if the cause is unavailable or
    unrecognized. Of these, only ``deployer_share`` permits resending the
    same signed deploy.

    ``deploy_id`` is always the submitted deploy's signature. For
    ``seed_reuse``, the message names the other deploy that holds the seed.
    """

    def __init__(
        self,
        deploy_id: str,
        code: str,
        message: str,
        retryable: Optional[bool] = None,
        retry_after: Optional[float] = None,
        congestion: Optional[str] = None,
    ) -> None:
        self.deploy_id = deploy_id
        self.code = code
        self.retryable = NODE_REFUSAL_CODES.get(code, False) if retryable is None else retryable
        self.retry_after = retry_after
        self.congestion = congestion
        super().__init__(f"Deploy {deploy_id} not accepted ({code}): {message}")


def _retry_after(trailers: Tuple[Tuple[str, Union[str, bytes]], ...]) -> Optional[float]:
    for key, value in trailers:
        if key == "retry-after":
            text = value.decode("ascii", errors="replace") if isinstance(value, bytes) else value
            seconds = text.strip()
            if seconds.isascii() and seconds.isdigit():
                return float(seconds)
    return None


def _queue_cause(trailers: Tuple[Tuple[str, Union[str, bytes]], ...]) -> Tuple[bool, Optional[str]]:
    """Return whether a usable ``cause`` trailer is present and its value.

    A present but unrecognized cause returns ``(True, None)`` so it still
    overrides the legacy message. Missing, empty or undecodable values return
    ``(False, None)`` so the message remains authoritative.
    """
    for key, value in trailers:
        if key != "cause" or not value or not value.isascii():
            continue
        cause = value.decode("ascii") if isinstance(value, bytes) else value
        if cause.isprintable():
            return True, cause if cause in _QUEUE_CONGESTION_CAUSES else None
    return False, None


def _queue_refusal(deploy_id: str, error: grpc.RpcError) -> Optional[DeployAdmissionRefused]:
    code_fn = getattr(error, "code", None)
    details_fn = getattr(error, "details", None)
    if not callable(code_fn) or not callable(details_fn):
        return None
    status, details = code_fn(), details_fn() or ""
    metadata_fn = getattr(error, "trailing_metadata", None)
    trailers = tuple((metadata_fn() if callable(metadata_fn) else None) or ())

    if status == grpc.StatusCode.RESOURCE_EXHAUSTED:
        cause_present, cause = _queue_cause(trailers)
        if cause is not None:
            # A recognized structured cause (node #1123) identifies a
            # queue-full refusal even if the queue rewords its message.
            return DeployAdmissionRefused(
                deploy_id,
                _QUEUE_FULL_CODE,
                details,
                cause == "deployer_share",
                _retry_after(trailers),
                cause,
            )
        for prefix, legacy_congestion in _QUEUE_FULL_PREFIXES:
            if details.startswith(prefix):
                congestion = None if cause_present else legacy_congestion
                return DeployAdmissionRefused(
                    deploy_id,
                    _QUEUE_FULL_CODE,
                    details,
                    congestion == "deployer_share",
                    _retry_after(trailers),
                    congestion,
                )
        return None

    if status == grpc.StatusCode.UNAVAILABLE:
        for prefix, code in _QUEUE_UNAVAILABLE:
            if details.startswith(prefix):
                return DeployAdmissionRefused(
                    deploy_id,
                    code,
                    details,
                    True,
                    _retry_after(trailers),
                    None,
                )
    return None


class DeploySubmissionUnknown(F1r3flyClientException):
    """A lost RPC response may follow admission; reconcile this deploy ID."""

    def __init__(self, deploy_id: str, message: str) -> None:
        self.deploy_id = deploy_id
        super().__init__(f"Deploy {deploy_id} submission outcome unknown: {message}")


class DataQueries:
    @staticmethod
    def public_names(names: List[str]) -> Par:
        exprs = [Expr(g_string=n) for n in names]
        return Par(exprs=exprs)

    @staticmethod
    def deploy_id(deploy_id: str) -> Par:
        g_deploy_id = GDeployId(sig=bytes.fromhex(deploy_id))
        g_unforgeable = GUnforgeable(g_deploy_id_body=g_deploy_id)
        return Par(unforgeables=[g_unforgeable])


class F1r3flyClient:
    def __init__(
        self,
        host: str,
        port: int,
        grpc_options: Optional[Tuple[Tuple[str, Union[str, int]], ...]] = None,
        compress: bool = False,
        timeout: float = 30.0,
    ):
        compression = grpc.Compression.Gzip if compress else None
        self.channel = grpc.insecure_channel("{}:{}".format(host, port), grpc_options, compression)
        self._deploy_stub = DeployServiceStub(self.channel)
        self.timeout = timeout
        self.param: Optional[Params] = None

    def close(self) -> None:
        self.channel.close()

    def __enter__(self) -> "F1r3flyClient":
        return self

    def __exit__(
        self,
        exc_type: Optional[Type[BaseException]],
        exc_val: Optional[BaseException],
        exc_tb: Optional[TracebackType],
    ) -> None:
        self.close()

    def install_param(self, param: Params) -> None:
        self.param = param

    def _check_response(self, response: GRPC_Response_T) -> None:
        logger.debug("gRPC response: %s", response)
        if response.WhichOneof("message") == "error":
            raise F1r3flyClientException("\n".join(response.error.messages))

    def _handle_stream(
        self, response: Iterable[GRPC_StreamResponse_T]
    ) -> List[GRPC_StreamResponse_T]:
        result = []
        for resp in response:
            self._check_response(resp)
            result.append(resp)
        return result

    def deploy_with_vabn_filled(
        self,
        key: PrivateKey,
        term: str,
        phlo_price: Optional[int] = None,
        phlo_limit: Optional[int] = None,
        timestamp_millis: int = -1,
        shard_id: str = "",
        *,
        default_phlo_limit: int = DEFAULT_PHLO_LIMIT,
    ) -> str:
        latest_blocks = self.show_blocks(1)
        # when the genesis block is not ready, it would be empty in show_blocks
        # it could return more than 1 block when there are multiple blocks at the same height
        assert len(latest_blocks) >= 1, "No latest block found"
        latest_block = latest_blocks[0]
        latest_block_num = latest_block.blockNumber
        return self.deploy(
            key,
            term,
            phlo_price,
            phlo_limit,
            latest_block_num,
            timestamp_millis,
            shard_id,
            default_phlo_limit=default_phlo_limit,
        )

    def exploratory_deploy(
        self, term: str, blockHash: str, usePreStateHash: bool = False
    ) -> List[Par]:
        exploratory_query = ExploratoryDeployQuery(
            term=term, blockHash=blockHash, usePreStateHash=usePreStateHash
        )
        response = self._deploy_stub.exploratoryDeploy(exploratory_query, timeout=self.timeout)
        self._check_response(response)
        return list(response.result.postBlockData)

    def read_channel(self, channel: str, block_hash: str = "") -> Any:
        """Peek the current value on a named channel via a non-consuming
        exploratory read (``<<-``), returning the auto-typed Python value
        (``dict`` for a Map, ``int`` for an Int, ``str`` for a String, ...),
        or ``None`` when the channel holds no value.

        Read-only: no block created, no phlo consumed. ``channel`` is the bare
        name used as ``@"<channel>"`` in the contract. Reading against the
        latest state by default; pass ``block_hash`` to read at a specific
        block (e.g. a finalized hash).
        """
        term = f'new return in {{ for (@v <<- @"{channel}") {{ return!(v) }} }}'
        results = self.exploratory_deploy(term, block_hash)
        if not results:
            return None
        return par_value(results[0])

    def deploy(
        self,
        key: PrivateKey,
        term: str,
        phlo_price: Optional[int] = None,
        phlo_limit: Optional[int] = None,
        valid_after_block_no: int = -1,
        timestamp_millis: int = -1,
        shard_id: str = "",
        *,
        default_phlo_limit: int = DEFAULT_PHLO_LIMIT,
    ) -> str:
        price, limit = self.resolve_deploy_phlo(phlo_price, phlo_limit, default_phlo_limit)
        deploy_data = create_deploy_data(
            key, term, price, limit, valid_after_block_no, timestamp_millis, shard_id
        )
        return self.send_deploy(deploy_data)

    def send_deploy(self, deploy: DeployDataProto) -> str:
        deploy_id = deploy.sig.hex()
        try:
            response = self._deploy_stub.doDeploy(deploy, timeout=self.timeout)
        except grpc.RpcError as error:
            refusal = _queue_refusal(deploy_id, error)
            if refusal is not None:
                raise refusal from error
            raise DeploySubmissionUnknown(deploy_id, str(error)) from error
        if response.WhichOneof("message") == "error":
            messages = list(response.error.messages)
            if len(messages) == 1:
                message = messages[0]
                code = message.partition(":")[0].strip()
                if code in NODE_REFUSAL_CODES:
                    raise DeployAdmissionRefused(deploy_id, code, message)
                # The node or its deploy queue already holds this signed deploy.
                # Match the complete sentence, not a message that happens to
                # contain both the phrase and this signature.
                if deploy_id and message == _ALREADY_KNOWN_PREFIX + deploy_id:
                    return deploy_id
        self._check_response(response)
        if response.WhichOneof("message") != "result":
            raise DeploySubmissionUnknown(deploy_id, "missing deploy response")
        # The signature identifies the original signed deploy; never re-sign here.
        return deploy_id

    def show_block(self, block_hash: str) -> BlockInfo:
        block_query = BlockQuery(hash=block_hash)
        response = self._deploy_stub.getBlock(block_query, timeout=self.timeout)
        self._check_response(response)
        return response.blockInfo

    def show_blocks(self, depth: int = 1) -> List[LightBlockInfo]:
        blocks_query = BlocksQuery(depth=depth)
        response = self._deploy_stub.getBlocks(blocks_query, timeout=self.timeout)
        result = self._handle_stream(response)
        return list(map(lambda x: x.blockInfo, result))  # type: ignore

    def find_deploy(self, deploy_id: str) -> LightBlockInfo:
        find_deploy_query = FindDeployQuery(deployId=bytes.fromhex(deploy_id))
        response = self._deploy_stub.findDeploy(find_deploy_query, timeout=self.timeout)
        self._check_response(response)
        return response.blockInfo

    def last_finalized_block(self) -> BlockInfo:
        last_finalized_query = LastFinalizedBlockQuery()
        response = self._deploy_stub.lastFinalizedBlock(last_finalized_query, timeout=self.timeout)
        self._check_response(response)
        return response.blockInfo

    def is_finalized(self, block_hash: str) -> bool:
        is_finalized_query = IsFinalizedQuery(hash=block_hash)
        response = self._deploy_stub.isFinalized(is_finalized_query, timeout=self.timeout)
        self._check_response(response)
        return response.isFinalized

    def deploy_finalization_status(self, deploy_sig_hex: str) -> DeployFinalizationStatusInfo:
        """Query canonical-state finalization status for a deploy by its signature.

        Prefer this over ``is_finalized(block_hash)`` for deploy tracking.
        ``is_finalized`` can return True for a block whose deploy effects were
        dropped by multi-parent merge rejection; this API reports the deploy's
        actual state in canonical state.

        Returns a ``DeployFinalizationStatusInfo`` with:
          - ``state``: ``DeployFinalizationStateProto`` enum
            (``DEPLOY_STATE_FINALIZED`` / ``FAILED`` / ``PENDING`` / ``EXPIRED``,
            or value 5, ``REJECTED``, from a deploy queue)
          - ``rejectionCount``: number of times this deploy was rejected during
            merges (monotonically increases, carries through to terminal states)
          - ``latestBlockHash``: bytes of the most recent canonical block
            containing this deploy sig; empty/absent when the deploy has
            never been included.
        """
        query = DeployFinalizationStatusQuery(deploySig=bytes.fromhex(deploy_sig_hex))
        response = self._deploy_stub.deployFinalizationStatus(query, timeout=self.timeout)
        self._check_response(response)
        return response.status

    def status(self) -> Status:
        """Get node status. Returns Status proto object."""
        from google.protobuf.empty_pb2 import Empty

        response = self._deploy_stub.status(Empty(), timeout=self.timeout)
        self._check_response(response)
        return response.status

    def resolve_deploy_phlo(
        self,
        price: Optional[int],
        limit: Optional[int],
        default_limit: int = DEFAULT_PHLO_LIMIT,
    ) -> Tuple[int, int]:
        """Resolve the price and limit to sign for a deploy on this node.

        An omitted ``price`` becomes the node's exact minimum; an explicit
        price must not be below it. An omitted ``limit`` becomes
        ``default_limit``, capped at the node's ``maxPhloLimit``; an explicit
        limit must not exceed that cap.

        Raises:
            ValueError: If the limit is not a positive int64, the price is
                not a valid token amount, the price is below the node's
                minimum, an explicit limit is above the node's maximum, or
                the node reports a non-positive limit cap.
        """
        requested = default_limit if limit is None else limit
        if (
            isinstance(requested, bool)
            or not isinstance(requested, int)
            or not 0 < requested < 2**63
        ):
            raise ValueError("Phlo limit must be a positive int64")
        status = self.status()
        minimum = token_amount.parse(status.minPhloPrice)
        if price is None:
            price = minimum
        else:
            token_amount.encode(price)
            if price < minimum:
                raise ValueError(f"Phlo price is below the validator minimum of {minimum}")
        if status.HasField("maxPhloLimit"):
            cap = status.maxPhloLimit
            if cap <= 0:
                raise ValueError("Validator reported an invalid maximum Phlo limit")
            if limit is None:
                requested = min(requested, cap)
            elif requested > cap:
                raise ValueError(f"Phlo limit {requested} is above the validator maximum of {cap}")
        return price, requested

    def bond_status(self, public_key_hex: str) -> bool:
        """Check if a public key is bonded. Returns bool."""
        public_key_bytes = bytes.fromhex(public_key_hex)
        query = BondStatusQuery(publicKey=public_key_bytes)
        response = self._deploy_stub.bondStatus(query, timeout=self.timeout)
        self._check_response(response)
        return response.isBonded

    def propose(self, is_async: bool = False) -> str:
        stub = ProposeServiceStub(self.channel)
        response: ProposeResponse = stub.propose(
            ProposeQuery(isAsync=is_async), timeout=self.timeout
        )
        self._check_response(response)
        match_result = propose_result_match.match(response.result)
        assert match_result is not None
        return match_result.group("block_hash")

    def get_data_at_par(
        self, par: Par, block_hash: str, use_pre_state_hash: bool = False
    ) -> Optional[RhoDataPayload]:
        query = DataAtNameByBlockQuery(
            par=par, blockHash=block_hash, usePreStateHash=use_pre_state_hash
        )
        response = self._deploy_stub.getDataAtName(query, timeout=self.timeout)
        if response.WhichOneof("message") == "error":
            error_msg = "\n".join(response.error.messages)
            if "No data found" in error_msg:
                return None
            raise F1r3flyClientException(error_msg)
        wrapped = response.payload
        return RhoDataPayload.FromString(wrapped.SerializeToString())

    def get_data_at_deploy_id(
        self, deploy_id: str, block_hash: str = ""
    ) -> Optional[RhoDataPayload]:
        """Get data sent to a deploy's deployId channel.

        Requires block_hash — queries against a specific block's post-state
        via getDataAtName gRPC method.
        """
        if not block_hash:
            raise F1r3flyClientException("block_hash is required for get_data_at_deploy_id")
        par = DataQueries.deploy_id(deploy_id)
        return self.get_data_at_par(par, block_hash)

    def show_main_chain(self, depth: int = 1) -> List[LightBlockInfo]:
        """Get blocks on the main chain. Streaming. Returns LightBlockInfo list."""
        blocks_query = BlocksQuery(depth=depth)
        response = self._deploy_stub.showMainChain(blocks_query, timeout=self.timeout)
        result = self._handle_stream(response)
        return list(map(lambda x: x.blockInfo, result))  # type: ignore

    def get_blocks_by_heights(
        self, start_block_number: int, end_block_number: int
    ) -> List[LightBlockInfo]:
        query = BlocksQueryByHeight(
            startBlockNumber=start_block_number, endBlockNumber=end_block_number
        )
        response = self._deploy_stub.getBlocksByHeights(query, timeout=self.timeout)
        result = self._handle_stream(response)
        return list(map(lambda x: x.blockInfo, result))  # type: ignore

    def get_continuation(self, par: Par, depth: int = 1) -> ContinuationAtNameResponse:
        query = ContinuationAtNameQuery(depth=depth, names=[par])
        response = self._deploy_stub.listenForContinuationAtName(query, timeout=self.timeout)
        self._check_response(response)
        return response

    def previewPrivateNames(
        self, public_key: PublicKey, timestamp: int, valid_after_block_no: int, nameQty: int
    ) -> PrivateNamePreviewResponse:
        query = PrivateNamePreviewQuery(
            user=public_key.to_bytes(),
            timestamp=timestamp,
            validAfterBlockNumber=valid_after_block_no,
            nameQty=nameQty,
        )
        response = self._deploy_stub.previewPrivateNames(query, timeout=self.timeout)
        self._check_response(response)
        return response

    def get_event_data(self, block_hash: str, force_replay: bool = False) -> EventInfoResponse:
        """Get block execution trace (COMM/produce/consume events per deploy)."""
        query = ReportQuery(hash=block_hash, forceReplay=force_replay)
        response = self._deploy_stub.getEventByHash(query, timeout=self.timeout)
        self._check_response(response)
        return response

    def visual_dag(self, depth: int, showJustificationLines: bool, startBlockNumber: int) -> str:
        query = VisualizeDagQuery(
            depth=depth,
            showJustificationLines=showJustificationLines,
            startBlockNumber=startBlockNumber,
        )
        response = self._deploy_stub.visualizeDag(query, timeout=self.timeout)
        result = self._handle_stream(response)
        return "".join(list(map(lambda x: x.content, result)))  # type: ignore

    def upload_file(
        self,
        metadata: FileUploadMetadata,
        data: bytes,
        chunk_size: int = DEFAULT_CHUNK_SIZE,
        timeout: Optional[float] = None,
    ) -> FileUploadResult:
        """Upload a file via the streaming uploadFile RPC.

        Sends the metadata as the first chunk, followed by binary data
        chunks. Returns the FileUploadResult on success.

        Args:
            metadata: Signed FileUploadMetadata (use create_file_upload_metadata).
            data: Raw file bytes to upload.
            chunk_size: Size of each data chunk (default 1 MB).
            timeout: Optional gRPC deadline in seconds.

        Returns:
            FileUploadResult with fileHash, deployId, and cost info.

        Raises:
            F1r3flyClientException: On server-side errors.
        """

        def _chunk_iterator() -> Iterator[FileUploadChunk]:
            yield FileUploadChunk(metadata=metadata)
            offset = 0
            while offset < len(data):
                end = min(offset + chunk_size, len(data))
                yield FileUploadChunk(data=data[offset:end])
                offset = end

        response = self._deploy_stub.uploadFile(
            _chunk_iterator(),
            timeout=timeout,
        )
        self._check_response(response)
        return response.result

    def upload_file_from_path(
        self,
        key: "PrivateKey",
        file_path: str,
        phlo_price: int,
        phlo_limit: int,
        valid_after_block_no: int = -1,
        shard_id: str = "",
        chunk_size: int = DEFAULT_CHUNK_SIZE,
        timeout: Optional[float] = None,
    ) -> FileUploadResult:
        """Upload a file by path with automatic metadata construction.

        Uses a two-pass approach to avoid loading the entire file into
        memory:

        1. First pass — stream through the file to compute Blake2b-256.
        2. Second pass — re-open the file and yield chunks lazily to
           the gRPC stream.

        Args:
            key: Private key for signing.
            file_path: Path to the file to upload.
            phlo_price: Phlo price per unit.
            phlo_limit: Maximum phlo to spend.
            valid_after_block_no: Block number validity constraint.
            shard_id: Target shard identifier.
            chunk_size: Size of each data chunk (default 1 MB).
            timeout: Optional gRPC deadline in seconds.

        Returns:
            FileUploadResult with fileHash, deployId, and cost info.
        """
        # --- pass 1: hash without loading entire file ---------------
        file_hash = blake2b_256_hex_file(file_path, chunk_size)
        file_name = os.path.basename(file_path)
        file_size = os.path.getsize(file_path)

        metadata = create_file_upload_metadata(
            key=key,
            file_hash=file_hash,
            file_size=file_size,
            file_name=file_name,
            phlo_price=phlo_price,
            phlo_limit=phlo_limit,
            valid_after_block_no=valid_after_block_no,
            shard_id=shard_id,
        )

        # --- pass 2: stream chunks lazily from disk -----------------
        def _chunk_iterator() -> Iterator[FileUploadChunk]:
            yield FileUploadChunk(metadata=metadata)
            with open(file_path, "rb") as fh:
                while True:
                    buf = fh.read(chunk_size)
                    if not buf:
                        break
                    yield FileUploadChunk(data=buf)

        response = self._deploy_stub.uploadFile(
            _chunk_iterator(),
            timeout=timeout,
        )
        self._check_response(response)
        return response.result

    def download_file(
        self,
        file_hash: str,
        offset: int = 0,
        timeout: Optional[float] = None,
    ) -> bytes:
        """Download a file via the streaming downloadFile RPC.

        Collects all chunks in memory and returns the complete content.
        For large files prefer :meth:`download_file_to_path` which
        writes directly to disk.

        Only works on observer (read-only) nodes.

        Args:
            file_hash: Blake2b-256 hash of the file.
            offset: Resume offset in bytes (0 = start from beginning).
            timeout: Optional gRPC deadline in seconds.

        Returns:
            Raw file bytes.

        Raises:
            F1r3flyClientException: On NOT_FOUND, PERMISSION_DENIED, etc.
        """
        request = FileDownloadRequest(
            fileHash=file_hash,
            offset=offset,
        )
        response_stream = self._deploy_stub.downloadFile(
            request,
            timeout=timeout,
        )
        chunks: List[bytes] = []
        for chunk in response_stream:
            which = chunk.WhichOneof("chunk")
            if which == "data":
                chunks.append(chunk.data)
            # metadata chunk is informational, skip
        return b"".join(chunks)

    def download_file_to_path(
        self,
        file_hash: str,
        dest_path: str,
        offset: int = 0,
        timeout: Optional[float] = None,
    ) -> int:
        """Download a file and write it directly to *dest_path*.

        Unlike :meth:`download_file`, this method never holds the full
        file in memory — each chunk is flushed to disk immediately.

        Only works on observer (read-only) nodes.

        Args:
            file_hash: Blake2b-256 hash of the file.
            dest_path: Local filesystem path to write the file to.
            offset: Resume offset in bytes (0 = start from beginning).
            timeout: Optional gRPC deadline in seconds.

        Returns:
            Total number of bytes written.

        Raises:
            F1r3flyClientException: On NOT_FOUND, PERMISSION_DENIED, etc.
        """
        request = FileDownloadRequest(
            fileHash=file_hash,
            offset=offset,
        )
        response_stream = self._deploy_stub.downloadFile(
            request,
            timeout=timeout,
        )
        bytes_written = 0
        with open(dest_path, "wb") as fh:
            for chunk in response_stream:
                which = chunk.WhichOneof("chunk")
                if which == "data":
                    fh.write(chunk.data)
                    bytes_written += len(chunk.data)
        return bytes_written

    def get_transaction(self, block_hash: str) -> List[DeployWithTransaction]:
        if self.param is None:
            raise ValueError("You haven't install your network param.")
        transactions = []
        event_data = self.get_event_data(block_hash)
        deploys = event_data.result.deploys
        for deploy in deploys:
            # it is possible that the user deploy doesn't generate
            # any comm events . So there are only two report in the response.
            if len(deploy.report) == 2:
                continue
            # normally there are precharge, user and refund deploy, 3 totally.
            elif len(deploy.report) == 3:
                precharge = deploy.report[0]
                user = deploy.report[1]
                refund = deploy.report[2]
                report = Report(precharge, user, refund)
                transactions.append(
                    DeployWithTransaction(
                        deploy.deployInfo,
                        find_transfer_comm(report.user, self.param.transfer_unforgeable),
                    )
                )
        return transactions


def find_transfer_comm(
    report: SingleReport, transfer_template_unforgeable: Par
) -> List[Transaction]:
    transfers = []
    transactions = []
    for event in report.events:
        report_type = event.WhichOneof("report")
        if report_type == "comm":
            channel = event.comm.consume.channels[0]
            if channel == transfer_template_unforgeable:
                transfers.append(event)
                from_addr = event.comm.produces[0].data.pars[0].exprs[0].g_string
                to_addr = event.comm.produces[0].data.pars[2].exprs[0].g_string
                amount = par_as_int(event.comm.produces[0].data.pars[3])
                ret = event.comm.produces[0].data.pars[5]
                transactions.append(Transaction(from_addr, to_addr, amount, ret, None))
    for transaction in transactions:
        for event in report.events:
            report_type = event.WhichOneof("report")
            if report_type == "produce":
                channel = event.produce.channel
                if channel == transaction.ret_unforgeable:
                    data = event.produce.data
                    # transfer result True or False
                    result = data.pars[0].exprs[0].e_tuple_body.ps[0].exprs[0].g_bool
                    if result:
                        reason = ""
                    else:
                        reason = data.pars[0].exprs[0].e_tuple_body.ps[1].exprs[0].g_string
                    transaction.success = (result, reason)
        if transaction.success is None:
            transaction.success = (
                True,
                "Possibly the transfer toAddr wallet is not created in chain. "
                "Create the wallet to make transaction succeed.",
            )
    return transactions
