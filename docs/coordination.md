# Coordination with system-integration and f1r3node-rust

pyf1r3fly, system-integration and f1r3node-rust pin each other. This document
gives the pin chain, the node trains, and the rules for a change that crosses
the repositories. Facts with a date can change. Check them before you act on
them.

## Pin chain

```mermaid
flowchart LR
    P["pyf1r3fly commit"] -->|"rev in pyproject.toml and poetry.lock"| S["system-integration commit"]
    S -->|"SYSTEM_INTEGRATION_REF in .github/oci-validation.env"| N["f1r3node-rust CI on dev, master, ca-canary, ca-release"]
    N -->|"node image"| I["pyf1r3fly integration CI (.github/node-image.env)"]
```

1. system-integration pins one pyf1r3fly commit in its `pyproject.toml` and
   `poetry.lock`.
2. Each f1r3node-rust branch pins one system-integration commit in
   `.github/oci-validation.env` (`SYSTEM_INTEGRATION_REF`). CI Parity makes
   all four node branches use the same pin.
3. The pyf1r3fly integration CI job runs a node image that
   `.github/node-image.env` pins by digest.

A pyf1r3fly change reaches node CI only after system-integration pins it and
f1r3node-rust repins system-integration. One pyf1r3fly commit must therefore
work against every node train.

## Node trains (2026-11-30)

| Node branches | Casper protocol | Notes |
|---------------|-----------------|-------|
| `dev`, `master` | 1 | Nodes do not report `casperProtocolVersion` |
| `ca-canary`, `ca-release` | 1 now, 7 after f1r3node-rust PR #1118 merges | Protocol 7 runs the v6 executor: blocks carry a v6 body, and slashing does not use slash system deploys |

system-integration pins its own test shards to protocol 1 in `conf/rust.conf`
until its v6 compatibility work closes. Its CI therefore runs protocol 1 on
every node train.

pyf1r3fly computes one block hash scheme: v4, from the node's validator
recovery change. A train that still hashes with scheme v3 must keep a
system-integration pin with an older pyf1r3fly until it merges that change.
When `ca-canary` merges it, the v6 body goes in the v4 header preimage where
pyf1r3fly puts it: right after the body's extra bytes.

## Current pins (2026-12-12)

| Pin | Value | Next step |
|-----|-------|-----------|
| `protobuf/SOURCE` | f1r3node-rust `b13ed0f55`, the head of PR #1118 (the `ca-canary` protos plus `Status.casperProtocolVersion`), with `CasperMessage.proto` merged with the validator recovery branch `3fd486031` | When `ca-canary` merges the validator recovery change, point `protobuf/SOURCE` at that merge commit. Regenerate only if the merged protos differ. |
| `.github/node-image.env` | Node commit `d7b4feb0f`, a protocol 1 node | Move it to a protocol 7 node to run the v6 path in the integration tier. |
| system-integration `pyproject.toml` | pyf1r3fly `4461d72`, before pull requests #17, #18 and #21 | Repin system-integration to `f47c4e5` (promotion #26), which includes them. Remove its unused `ecdsa` dependency at the same time. `CHANGELOG.md` gives the breaking changes. |

## Rules for changes across the repositories

- Do not change system-integration or f1r3node-rust from a pyf1r3fly session.
  Give the request to the user, or record it in the pull request text.
- Soak preflight and node pull request CI run the full system-integration
  suite. A failed test fails them, and so does a skipped test. Select
  protocol-specific tests at collection time. Do not skip them.
- Before you rename or remove a public pyf1r3fly name, search
  system-integration for it.
- When you change `.github/node-image.env`, change the image digest and
  `NODE_COMMIT` together. Find the commit from the node CI run that
  published the image.
- Run GitHub CLI commands as `env -u GITHUB_TOKEN -u GH_TOKEN gh ...`.

## Pin locations

```yaml cross-reference
reference:
  purpose: current
  repository: https://github.com/F1R3FLY-io/system-integration
  checkout: ../../system-integration
  revision: main
  path: pyproject.toml
  url: https://github.com/F1R3FLY-io/system-integration/blob/main/pyproject.toml
```

```yaml cross-reference
reference:
  purpose: current
  repository: https://github.com/F1R3FLY-io/f1r3node-rust
  checkout: ../../f1r3node-rust
  revision: dev
  path: .github/oci-validation.env
  url: https://github.com/F1R3FLY-io/f1r3node-rust/blob/dev/.github/oci-validation.env
```
