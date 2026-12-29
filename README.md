# pyf1r3fly

[![CI](https://github.com/F1R3FLY-io/pyf1r3fly/actions/workflows/python-package.yml/badge.svg?branch=dev)](https://github.com/F1R3FLY-io/pyf1r3fly/actions/workflows/python-package.yml)

pyf1r3fly is the Python client library for F1R3FLY nodes
([f1r3node-rust](https://github.com/F1R3FLY-io/f1r3node-rust)). It signs and
sends deploys, queries blocks and data over the gRPC API of the node, and
wraps the Proof-of-Stake and vault contracts.
[system-integration](https://github.com/F1R3FLY-io/system-integration) uses
it to test the node.

## Install

pyf1r3fly needs Python 3.10 or later. It is not on PyPI. Install it from a
commit of `main`:

    pip install "pyf1r3fly @ git+https://github.com/F1R3FLY-io/pyf1r3fly.git@<commit>"

With Poetry, as system-integration does:

```toml
[tool.poetry.dependencies]
pyf1r3fly = { git = "https://github.com/F1R3FLY-io/pyf1r3fly.git", rev = "<commit>" }
```

Pin a full commit, not a branch. [CHANGELOG.md](CHANGELOG.md) gives the
changes in each `main` commit. `pyproject.toml` lists the dependencies.

## Modules

| Module | Description |
|--------|-------------|
| `client.py` | `F1r3flyClient` -- gRPC client for deploys, block and data queries, deploy finalization status, node status and bond status. `casper_protocol_version(status)` and `F1r3flyClient.casper_protocol_version()` give the Casper protocol version of the node. They give 1 when the node does not report it (node `dev`). |
| `crypto.py` | `PrivateKey`, `PublicKey` -- SECP256k1 keys, signatures and vault addresses. `gen_block_hash_from_block` gives the Merkle block hash of the node (scheme v4). `block_commitment` and `commitment_hash` give the block commitment that slash evidence carries, and `equivocation_slash` builds a slash from two blocks with the evidence link of each. |
| `par.py` | `par_as_string`, `par_as_int`, `par_as_map`, etc. -- type-safe extraction from Rholang Par protobuf messages |
| `polling.py` | `poll_until`, `deploy_and_read`, `wait_for_finalized`, `wait_for_deploy_finalized`, `deploy_with_fallback` -- polling and deploy workflow utilities |
| `deploy.py` | `check_deploy_succeeded`, `check_deploy_errored`, `find_deploy_in_block` -- deploy result inspection |
| `contracts.py` | `registry_lookup`, `registry_query` -- read-only queries against on-chain contracts via exploratory deploy |
| `vault.py` | `VaultAPI(client)` -- token transfers and balance queries. Methods: `get_balance` (exploratory deploy, readonly only on Rust node), `deploy_get_balance` (real deploy via `DEPLOY_GET_BALANCE_RHO_TPL`, works on validators), `transfer`, `transfer_ensure`, `read_transfer_result`. Deploy methods use the client's signing shard. |
| `system_contracts.py` | `query_token_metadata` -- queries for genesis-deployed system contracts |
| `pos.py` | `PosAPI` -- Proof-of-Stake operations `bond`, `withdraw`, `reveal_random` and `pos_vault_transfer`. Reads: `get_bonds`, `get_rewards`, `get_withdrawers`, `get_coop_vault`, `get_epoch_length`. |
| `websocket.py` | `connect_ws`, `wait_for_events`, `validate_block_event` -- WebSocket `/ws/events` client with event type constants and connection retry |
| `util.py` | `create_deploy_data`, `sign_deploy_data` -- deploy proto construction and signing |

A client signs every deploy for one shard. Pin it with `F1r3flyClient(host, port, shard_id="testnet")`; otherwise the client takes the shard from the validator status it reads for deploy fees, and keeps it. A validator that reports another shard is refused. Create a new client when switching networks. The offline `sign-deploy` and `submit-deploy` commands require `--shard-id` or `FIREFLY_SHARD_ID`, with the same value for both.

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

[CONTRIBUTING.md](CONTRIBUTING.md) gives the rules for branches, commits,
pull requests and merges. This section gives the commands.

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
| `seed_reuse` | No, sign a new deploy with a different timestamp. The message names the deploy that holds the seed. |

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
| `RESOURCE_EXHAUSTED` | `deploy_queue_full` | `validator`, `validator_idle`, `shard`, `storage` | No. After `retry_after`, sign a new deploy with a current `valid_after_block_number`. For `validator_idle`, send it to a different validator. |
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

A queue reports `DEPLOY_STATE_REJECTED` (value 5) when the node refused a
deploy that the queue released. `wait_for_deploy_finalized` then raises
`DeployError` immediately. It does not wait until its timeout.

RPC failures (including deadlines and unavailability) raise
`DeploySubmissionUnknown`, with the original `deploy_id` and chained RPC error.
They do not establish that the deploy was rejected. Reconcile that ID before
creating a new payment. Callers that retry should retain the original signed
proto and pass it to `send_deploy`.

`deploy_with_fallback` polls for inclusion by the original ID after an unknown
submission or acknowledgment. When it falls back to another endpoint, it sends
the same signed proto. A retryable refusal falls back immediately. Its
`retry_after` applies to the queue that refused, not to a different queue.

When an earlier attempt possibly succeeded, the helper uses that wait to check
inclusion on a reachable client before it sends the deploy again. After an
unknown outcome it checks a different client, because inclusion applies to
the full chain. A non-retryable refusal stops fallback. If an earlier unknown
submission is not resolved, the helper returns that error, also after a later
refusal.

## Documentation Map

| File | Purpose |
| --- | --- |
| [CONTRIBUTING.md](CONTRIBUTING.md) | Branches, commits, pull requests, merges and the node interface rules |
| [CHANGELOG.md](CHANGELOG.md) | The changes in each `main` commit, with the breaking changes |
| [SECURITY.md](SECURITY.md) | How to report a vulnerability |
| [docs/coordination.md](docs/coordination.md) | The pins between pyf1r3fly, system-integration and f1r3node-rust, and the node trains |
| [docs/ToDos.md](docs/ToDos.md) | Open epics and tasks, with claims |
| [docs/UserStories.md](docs/UserStories.md) | The needs that the epics come from |
| [docs/Backlog.md](docs/Backlog.md) | Deferred work |
| [docs/CompletedTasks.md](docs/CompletedTasks.md) | Completed epics |
| [AGENTS.md](AGENTS.md), [CLAUDE.md](CLAUDE.md) | Instructions for AI coding agents |
| [.github/pull_request_template.md](.github/pull_request_template.md) | The pull request template |

## Security Notice

No one has done a security audit of this library. Examine it before you use it
for keys or transfers of material value. Report a vulnerability as
[SECURITY.md](SECURITY.md) tells you.

## License

GNU General Public License, version 3. See [LICENSE](LICENSE).
