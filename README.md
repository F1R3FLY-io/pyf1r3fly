# pyf1r3fly

Python client library for F1R3fly Node RPC.

## Install

pyf1r3fly is a Python 3 library for interfacing with F1R3fly Node gRPC API. You can
install it for current user by running:

	pip3 install -U pyf1r3fly

See `pyproject.toml` for information about 3rd party library dependencies.

## Modules

| Module | Description |
|--------|-------------|
| `client.py` | `F1r3flyClient` -- gRPC client for deploy, block query, data query, deploy finalization status, status, bond status; `casper_protocol_version(status)` / `F1r3flyClient.casper_protocol_version()` -- the node's Casper protocol version, 1 when the node does not report it (node `dev`) |
| `crypto.py` | `PrivateKey`, `PublicKey` -- SECP256k1 key handling, vault address derivation; `gen_block_hash_from_block`, `block_commitment`, `commitment_hash` -- the node's Merkle block hash (scheme v3) and the block commitment slash evidence carries |
| `par.py` | `par_as_string`, `par_as_int`, `par_as_map`, etc. -- type-safe extraction from Rholang Par protobuf messages |
| `polling.py` | `poll_until`, `deploy_and_read`, `wait_for_finalized`, `wait_for_deploy_finalized`, `deploy_with_fallback` -- polling and deploy workflow utilities |
| `deploy.py` | `check_deploy_succeeded`, `check_deploy_errored`, `find_deploy_in_block` -- deploy result inspection |
| `contracts.py` | `registry_lookup`, `registry_query` -- read-only queries against on-chain contracts via exploratory deploy |
| `vault.py` | `VaultAPI(client, shard_id='root')` -- token transfers and balance queries. Methods: `get_balance` (exploratory deploy, readonly only on Rust node), `deploy_get_balance` (real deploy via `DEPLOY_GET_BALANCE_RHO_TPL`, works on validators), `transfer`, `transfer_ensure`, `read_transfer_result`. All deploy methods use the constructor's `shard_id`. |
| `system_contracts.py` | `query_token_metadata` -- queries for genesis-deployed system contracts |
| `pos.py` | `PosAPI` -- Proof-of-Stake operations: `bond`, `withdraw`, `reveal_random`, `pos_vault_transfer`; reads `get_bonds`, `get_rewards`, `get_withdrawers`, `get_coop_vault`, `get_epoch_length` |
| `websocket.py` | `connect_ws`, `wait_for_events`, `validate_block_event` -- WebSocket `/ws/events` client with event type constants and connection retry |
| `util.py` | `create_deploy_data`, `sign_deploy_data` -- deploy proto construction and signing |

## Quick Start

```python
from f1r3fly.client import F1r3flyClient
from f1r3fly.crypto import PrivateKey
from f1r3fly.polling import deploy_and_read
from f1r3fly.par import par_as_int

key = PrivateKey.from_hex("your_private_key_hex")

with F1r3flyClient("localhost", 40401) as client:
    # Deploy and read result in one call
    pars, block_hash, block_number = deploy_and_read(
        client,
        "new deployId(`rho:system:deployId`) in { deployId!(42) }",
        key,
        inclusion_timeout=30,
        finalization_timeout=60,
    )
    value = par_as_int(pars[0])  # 42
```

## Examples

1. [generate private key and public key](https://github.com/F1R3FLY-io/pyf1r3fly/blob/main/examples/keys_example.py)
2. [sign a deploy with the private key](https://github.com/F1R3FLY-io/pyf1r3fly/blob/main/examples/sign_verify_examples.py)
3. [use grpc api to interact with f1r3node](https://github.com/F1R3FLY-io/pyf1r3fly/blob/main/examples/grpc_api_example.py)
4. [Vault Api to do transfer and check balance](https://github.com/F1R3FLY-io/pyf1r3fly/blob/main/examples/vault_example.py)

## Development

### Local Development Setup

1. Clone the repository and go to the project directory.

2. Run the setup script:
    ```bash
    ./scripts/setup-hooks.sh
    ```
    It creates `venv/` with the package and its development dependencies
    (`pip install -e ".[dev]"`), installs the git hooks, and sets the `gh`
    default repository (see "Opening a Pull Request").

3. Activate the virtual environment:
    ```bash
    source venv/bin/activate  # On Windows: venv\Scripts\activate
    ```

### Running Examples

After installing the package, you can run the examples:

```bash
python examples/keys_example.py
python examples/grpc_api_example.py
python examples/vault_example.py
```

Note: Some examples require a running F1R3fly Node instance to connect to.

### Updating Protocol Buffers

To update protocol buffers from upstream run:

    ./update-protobufs [NODE_SOURCE] [NODE_REF]
    ./update-generated

The first command replaces `./protobuf` with the `*.proto` files of
[f1r3node-rust](https://github.com/F1R3FLY-io/f1r3node-rust) at `NODE_REF`
(default `dev`; `NODE_SOURCE` may be a local clone) and records the node commit
in `protobuf/SOURCE`. The second command generates gRPC Python code for them
into the `f1r3fly.pb` package (`./f1r3fly/pb`). Use the `grpcio-tools` and
`mypy-protobuf` versions pinned in `pyproject.toml` so unchanged protos
regenerate byte for byte.

The block hash in `crypto.py` must match the node's: after updating protobufs,
run `f1r3fly/tests/test_block_hash.py`, whose fixtures are blocks a node
produced (`f1r3fly/tests/resources/blocks/SOURCE` names its revision).

### Running Tests and Linting

    python -m pytest                    # unit tier; the integration tier is deselected
    python -m mypy f1r3fly
    ruff check .
    ruff format --check .

`./scripts/check-changes.sh --all` runs all of these, and shellcheck on the
shell scripts. The git hooks run the same checks on commit and on push
(install them with `./scripts/setup-hooks.sh`).

The integration tier starts a standalone node from a f1r3node-rust binary:

    F1R3FLY_NODE_BINARY=/path/to/node python -m pytest -m integration f1r3fly/tests/integration

### Opening a Pull Request

GitHub records this repository as a fork of `rchain/pyrchain`. Its web UI and
`gh` therefore offer `rchain/pyrchain` as the default base for a new pull
request. Open pull requests against `F1R3FLY-io/pyf1r3fly`:

- **gh:** `./scripts/setup-hooks.sh` sets the default repository for this
  clone (`gh repo set-default F1R3FLY-io/pyf1r3fly`). After that,
  `gh pr create` targets this repository.
- **Web UI:** after the checks pass, the pre-push hook prints
  `Open a pull request:` with the correct link for each pushed branch. The
  link is the compare page of this repository, for example
  `https://github.com/F1R3FLY-io/pyf1r3fly/compare/dev...<your-branch>`.
  The link that `git push` prints and the "Compare & pull request" button
  select `rchain/pyrchain` as the base repository. Change it to
  `F1R3FLY-io/pyf1r3fly` before you create the pull request.
- **Base branch:** use `dev`. When you change the base repository, the base
  branch can stay `master`. This repository has a legacy `master` branch, but
  no workflow uses it. Only `promote/*` and `hotfix/*` branches go to `main`.

Use the pull request template (`.github/pull_request_template.md`). For
changes that the integration tier tests, name the node build.

### CI and Merging

Each pull request into `dev` or `main` runs 8 checks:

| Check | Workflow | What it does |
|---|---|---|
| Promotion Source | `python-package.yml` | Fails a pull request whose head is `dev` or `main` |
| Lint and static analysis | `python-package.yml` | `scripts/check-changes.sh --all`: ruff, YAML, shellcheck and mypy |
| Unit tests (Python 3.10 to 3.13) | `python-package.yml` | The unit tier, one check for each Python version |
| Integration tests (standalone node) | `python-package.yml` | The integration tier, on the node image that `.github/node-image.env` pins |
| Markdown Link Check | `markdown-link-check.yml` | Checks the links in the Markdown files |

To change the node that the integration tests use, change `NODE_IMAGE` and
`NODE_COMMIT` in `.github/node-image.env` together.

Changes reach `dev` first:

1. Open a pull request into `dev`. A maintainer approves it.
2. When the checks pass, tick Mergify's queue checkbox on the pull request, or
   comment `@Mergifyio queue`. Mergify does not queue a pull request without
   this request. It merges with a merge commit (`.mergify.yml`).
3. To release, a maintainer runs **Promote and Back-merge** from the Actions
   tab, on `main`, with `operation` set to `promote`. The workflow opens a
   pull request from a temporary `promote/*` branch into `main`. A different
   maintainer approves it, and Mergify merges it.
4. After a promotion, run the same workflow with `operation` set to
   `backmerge`. It opens a pull request that brings `main` back into `dev`.

Branch rulesets protect `dev` and `main`. They require a pull request with an
approval and the 8 checks, and they prevent deletion and force pushes.
`CLAUDE.md` gives the details.

## Deploy admission failures

For node [#789](https://github.com/F1R3FLY-io/f1r3node-rust/pull/789),
`send_deploy` raises `DeployAdmissionRefused` only for an explicit gRPC service
error with one of these leading codes. Its `code` distinguishes the reasons,
`deploy_id` retains the signed ID and `retryable` says whether the same signed
deploy can be sent again. Other service errors keep `F1r3flyClientException`.

| Code | `retryable` |
|---|---|
| `deploy_pool_busy`, `deploy_admission_busy` | Yes |
| `invalid_deploy_window` | Yes, once the chain reaches the validity height |
| `validator_not_bonded` | Yes, send the same signed deploy to a bonded validator while it remains valid |
| `deploy_too_large`, `deploy_expired` | No, build a new deploy |
| `seed_reuse` | No, sign a new deploy with a different timestamp; the message names the deploy holding the seed |

A service error saying exactly `Deploy already known: <signature hex>` for the
submitted signature means the node already holds the deploy, so `send_deploy`
returns its ID. A message that merely contains that phrase and signature is
not treated as acceptance.

A [deploy queue (#990)](https://github.com/F1R3FLY-io/f1r3node-rust/pull/990)
can serve a validator's client ports. It answers the node's own refusals as
above. Its capacity and availability refusals are gRPC statuses, which
`send_deploy` also raises as `DeployAdmissionRefused`, with `retry_after` in
seconds from the `retry-after` metadata. The queue did not hold the deploy.

| gRPC status | `code` | `congestion` | `retryable` |
|---|---|---|---|
| `RESOURCE_EXHAUSTED` | `deploy_queue_full` | `validator`, `validator_idle`, `shard`, `storage` | No: after `retry_after`, sign a new deploy with a current `valid_after_block_number`; for `validator_idle`, send it to another validator |
| `RESOURCE_EXHAUSTED` | `deploy_queue_full` | `deployer_share` | Yes, after `retry_after` |
| `RESOURCE_EXHAUSTED` | `deploy_queue_full` | none | No |
| `UNAVAILABLE` | `node_unavailable`, `deploy_queue_stopped` | none | Yes |

[Node #1123](https://github.com/F1R3FLY-io/f1r3node-rust/pull/1123) adds
structured gRPC `cause` metadata to queue-full refusals. A recognized cause on
`RESOURCE_EXHAUSTED` identifies a queue-full refusal even if the message is
reworded, and `send_deploy` uses it for `congestion`. The message prefix remains
the fallback for older queues. An unfamiliar value leaves `congestion` unset.
A missing, empty, or undecodable value falls back to the older queue's message.
Other `RESOURCE_EXHAUSTED` statuses can leave the submission outcome unknown.

A queue reports `DEPLOY_STATE_REJECTED` (value 5) for a deploy the node refused
when the queue released it; `wait_for_deploy_finalized` raises `DeployError`
for it instead of waiting until its timeout.

RPC failures (including deadlines and unavailability) raise
`DeploySubmissionUnknown`, with the original `deploy_id` and chained RPC error.
They do not establish that the deploy was rejected. Reconcile that ID before
creating a new payment. Callers that retry should retain the original signed
proto and pass it to `send_deploy`.

`deploy_with_fallback` polls for inclusion by the original ID after an unknown
submission or acknowledgment. When it falls back to another endpoint, it sends
the same signed proto. A retryable refusal falls back immediately: its
`retry_after` describes the queue that refused and is not a wait before a
different queue. When an earlier attempt may have been accepted, the helper
uses that wait to check inclusion on a reachable client before resending. After
an unknown outcome it checks another client, because inclusion is chain-wide.
A non-retryable refusal stops fallback. If an earlier unknown submission
remains unresolved, the helper returns that error even after a later refusal.
