# Changelog

This file records the changes to pyf1r3fly that its users must know about.
pyf1r3fly has no released version. Users such as system-integration pin a
commit of `main`, so each section below is a merge into `main`. The newest
section is first.

Each pull request that changes the public API adds a line to **Unreleased**.
A promotion to `main` changes **Unreleased** into a section for the merge
commit. The old `v0.3.*` and `v0.4.0-alpha1` tags come from `rchain/pyrchain`.
They are not pyf1r3fly releases.

## Unreleased

### Breaking

- The signing shard is set only on the client: `F1r3flyClient(host, port, shard_id=...)` pins it, otherwise the client learns it from the validator. `shard_id` is removed from `deploy`, `deploy_with_vabn_filled`, `deploy_and_read`, `deploy_with_fallback`, `deploy_query_token_metadata`, `VaultAPI` and `PosAPI`.
- `F1r3flyClient.resolve_deploy_phlo` is removed. `resolve_deploy_parameters` returns the price, limit and shard.
- `sign-deploy` and `submit-deploy` require `--shard-id` or `FIREFLY_SHARD_ID`.
- `gen_block_hash_from_block` and `commitment_hash` follow the node's block
  hash scheme v4. The hash commits to the justifications in block order, which
  signing sorts by validator, with their count, to the block's statements and to
  its finalized floor.
  Blocks of a node that hashes with scheme v3 no longer verify.
- `BlockCommitmentProto` and the block body carry the statements root, the
  floor and the statements. A slash's evidence carries a link for each block.
- The statements root is a root over one root per statement kind, in the
  node's kind order. An evidence link carries only the recovery commitments and
  recoveries, and the root of each other kind in `withheldRoots`.
- `par_value` returns `None` for `Nil`.
- `Status.minPhloPrice`, `currentEpoch` and `epochLength` are optional.

### Added

- `CONTRIBUTING.md`, `SECURITY.md` and this changelog.
- `crypto.equivocation_slash` and `crypto.evidence_link`.
- The leaky bucket's protobufs: vote statements, the record-votes and
  resolve-claims system deploys, dishonest-vote slash evidence, and claims.
- `PosAPI.rejoin_from_ejection`, `get_active_validators`,
  `get_ejection_evidence`, `get_ejected_validators`, `get_pending_rejoins` and
  `get_freeze_history`.

## `main` at `f47c4e5` (2026-12-01, promotion #26)

No change to the `f1r3fly` package. Docs and git hooks only (#23, #24).

- The pre-push hook prints the pull request link for each pushed branch.

## `main` at `d84c07e` (2026-12-01, promotion #22)

### Breaking

- `F1r3flyClient.upload_file`, `upload_file_from_path`, `download_file`,
  `download_file_to_path` and `f1r3fly.util.create_file_upload_metadata` are
  removed. The node removed the file RPCs (#17).
- Keys and signatures use the `cryptography` package. `ecdsa` is no longer a
  dependency (#21).
  - A failed `verify` or `verify_block_hash` raises
    `f1r3fly.crypto.BadSignatureError`, a `ValueError`. It raised
    `ecdsa.keys.BadSignatureError` before.
  - `sign_deterministic` is still deterministic, but it makes different bytes.
    A non-empty `extra_entropy` raises `ValueError`.
  - `sign_block_hash` keeps its interface and makes low-S DER signatures.

### Added

- `f1r3fly.crypto.block_commitment(block)` and `commitment_hash(commitment)`,
  the block commitment that slash evidence carries (#17).
- `gen_block_hash_from_block` calculates the node's Merkle block hash (scheme
  v3), with the v6 body for protocol 7 blocks (#17).
- `F1r3flyClient.casper_protocol_version()` gives the node's Casper protocol
  version. It gives 1 when the node does not report the version (#17).
- The protocol buffers come from f1r3node-rust `b13ed0f55`, the head of
  f1r3node-rust PR #1118. They add fields and messages, and `DeployQueueV1`
  (#17).

### Changed

- The repository has git hooks, CI tiers, the Mergify merge queue and the
  promotion workflow (#18, #19). There is no change to the API.

## `main` at `4461d72` (2026-11-28, #16)

- A deploy without `phlo_price` uses the `minPhloPrice` of the node. An
  explicit price below that minimum raises
  `ValueError: Phlo price is below the validator minimum of N` before the
  client sends the deploy.
- The client limits `phlo_limit` to the `maxPhloLimit` of the node, if the
  node reports one.
- The price arguments of the client, PoS, vault, system-contract and polling
  helpers are optional (`None` by default).

## `main` at `f1f099f` (2026-11-27, #9)

- `send_deploy` raises `DeployAdmissionRefused` for an explicit refusal from
  the node or from a deploy queue. The [README](README.md#deploy-admission-failures)
  gives the codes.
- An RPC failure raises `DeploySubmissionUnknown`, because the deploy can still
  be on the chain.
- `wait_for_deploy_finalized` raises `DeployError` for `DEPLOY_STATE_REJECTED`.

## `main` at `e9cbb66` (2026-11-20, #15)

- `BOND_PHLO_LIMIT`, the default phlo limit of `PosAPI`, is 10,000,000. It was
  100,000,000, more than the node's default `max-phlo-limit`.

## `main` at `9ec3da8` (2026-11-17, #13)

- Deploys from one key in one process get different timestamps
  (`util.next_timestamp_millis`). The node refuses a second deploy with the
  same name seed.
- `previewPrivateNames` sends `validAfterBlockNumber`.

## `main` at `014d105` (2026-11-07, #11)

### Breaking

- Token amounts are unsigned 256-bit values (f1r3node-rust #881).
  `phloPrice` and `stake` are 32 big-endian bytes on the wire. A node without
  f1r3node-rust #881 refuses deploys from this client.

### Added

- `f1r3fly.token_amount` encodes, decodes and parses amounts. The public API
  keeps `int`.

## `main` at `34ff041` (2026-10-07, #8)

- `par_as_int` and `par_value` decode Rholang `BigInt` values. Before this
  change, `VaultAPI.get_balance` returned 0 for a `BigInt` balance.

## `main` at `175f2aa` (2026-06-23, #6)

### Added

- `f1r3fly.pos` (`PosAPI`), `f1r3fly.polling`, `f1r3fly.websocket`,
  `f1r3fly.par` and `f1r3fly.system_contracts`.

## `main` at `38fee99` (2026-04-01, #5)

- All gRPC calls have a 30-second timeout.
- `get_data_at_deploy_id` accepts `block_hash`.
- `get_data_at_par` gives `None` when the node has no data.
- The `pyf1r3fly status` CLI command.

## `main` at `0859d67` (2026-03-26, #4)

- File upload and download over gRPC streams. #17 removed them.

## `main` at `d0caac0` (2026-02-25, #3)

### Breaking

- The REV and RChain names are removed. `RClient` is `F1r3flyClient`,
  `get_rev_address` is `get_vault_address`, and the vault contract is
  `rho:vault:system`.

## `main` at `404481c` (2026-01-02, #1)

- The package name is `pyf1r3fly`. It needs Python 3.10 or later and uses
  `pyproject.toml`.
